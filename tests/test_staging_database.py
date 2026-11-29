"""One DuckDB instance stages every batch of records of a run (DUCKLKD-164).

Streams drain in parallel (up to 10 at once); each staging used to open an
instance of its own with the lake's whole memory limit and threads. They now
stage on cursors of one instance, with one memory limit, one thread pool and
one spill directory.
"""

from __future__ import annotations

import io
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

from target_ducklake.batch_files import StagingDatabase
from target_ducklake.target import Targetducklake

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb
    import pytest

    from tests.catalogs import Lake

LAKE_THREADS = 4


def _database(tmp_path: Path) -> StagingDatabase:
    return StagingDatabase(str(tmp_path / "spill"), lambda: ("512MB", LAKE_THREADS))


def _setting(cursor: duckdb.DuckDBPyConnection, name: str) -> object:
    return cursor.execute(f"SELECT current_setting('{name}')").fetchone()[0]


class TestStagingDatabase:
    """The instance, its cursors and their settings."""

    def test_not_opened_until_a_staging(self, tmp_path: Path) -> None:
        """A run that stages no records opens no instance."""
        database = _database(tmp_path)
        assert not database.is_open
        database.close()
        assert not database.is_open

    def test_cursors_share_one_instance(self, tmp_path: Path) -> None:
        """Both see the instance's memory limit and spill directory, in UTC."""
        database = _database(tmp_path)
        with (
            database.cursor({"threads": "1"}) as one,
            database.cursor({"threads": "1"}) as two,
        ):
            one.execute("CREATE TABLE shared AS SELECT 1 AS x")
            assert two.execute("SELECT x FROM shared").fetchall() == [(1,)]
            for cursor in (one, two):
                assert _setting(cursor, "memory_limit") == "488.2 MiB"
                assert _setting(cursor, "temp_directory") == str(tmp_path / "spill")
                assert _setting(cursor, "TimeZone") == "UTC"
        database.close()

    def test_a_cursors_temporary_tables_are_its_own(self, tmp_path: Path) -> None:
        """So two stagings' temporary tables of one name don't meet."""
        database = _database(tmp_path)
        with (
            database.cursor({"threads": "1"}) as one,
            database.cursor({"threads": "1"}) as two,
        ):
            one.execute("CREATE TEMPORARY TABLE t AS SELECT 1 AS x")
            two.execute("CREATE TEMPORARY TABLE t AS SELECT 2 AS x")
            assert one.execute("SELECT x FROM t").fetchall() == [(1,)]
            assert two.execute("SELECT x FROM t").fetchall() == [(2,)]
        database.close()

    def test_threads_are_those_asked_for_within_the_lakes(self, tmp_path: Path) -> None:
        """One small batch stages on one thread; several share the lake's."""
        database = _database(tmp_path)
        with database.cursor({"threads": "1"}) as one:
            assert _setting(one, "threads") == 1
            with database.cursor({"threads": "2"}) as two:
                assert _setting(two, "threads") == 1 + 2
                with database.cursor({"threads": "4"}) as three:
                    assert _setting(three, "threads") == LAKE_THREADS
            assert _setting(one, "threads") == 1
        database.close()

    def test_close_removes_the_spill_directory(self, tmp_path: Path) -> None:
        """And a later staging opens the instance again."""
        database = _database(tmp_path)
        with database.cursor({"threads": "1"}) as cursor:
            cursor.execute("SELECT 1")
        (tmp_path / "spill").mkdir(exist_ok=True)
        database.close()
        assert not database.is_open
        assert not (tmp_path / "spill").exists()

    def test_parallel_stagings(self, tmp_path: Path) -> None:
        """Ten threads at once, each on a cursor, each reading its own file."""
        database = _database(tmp_path)

        def stage(n: int) -> int:
            path = tmp_path / f"{n}.jsonl"
            path.write_text("".join(f'{{"v": {i}}}\n' for i in range(n * 100)))
            with database.cursor({"threads": "1"}) as cursor:
                cursor.execute(
                    "CREATE TEMPORARY TABLE t AS SELECT * FROM read_json(?)",
                    [str(path)],
                )
                return cursor.execute("SELECT count(*) FROM t").fetchone()[0]

        with ThreadPoolExecutor(10) as pool:
            assert list(pool.map(stage, range(1, 11))) == [
                n * 100 for n in range(1, 11)
            ]
        database.close()


def _messages(streams: int, records: int) -> str:
    messages: list[dict[str, Any]] = [
        {
            "type": "SCHEMA",
            "stream": f"t{s}",
            "schema": {
                "type": "object",
                "properties": {"id": {"type": "integer"}, "v": {"type": "string"}},
            },
            "key_properties": ["id"],
        }
        for s in range(streams)
    ]
    for i in range(records):
        messages.extend(
            {"type": "RECORD", "stream": f"t{s}", "record": {"id": i, "v": f"{s}"}}
            for s in range(streams)
        )
    return "".join(json.dumps(m) + "\n" for m in messages)


class TestRun:
    """A run's stagings, through the target."""

    def test_streams_stage_on_one_instance(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every batch of every stream, on cursors of one instance, closed at the end.

        On Postgres the streams drain in parallel; on SQLite one at a time.
        """
        instances: list[int] = []
        lock = threading.Lock()
        opened = StagingDatabase._opened  # noqa: SLF001 (counted)

        def counting(self: StagingDatabase) -> duckdb.DuckDBPyConnection:
            database = opened(self)
            with lock:
                instances.append(id(database))
            return database

        monkeypatch.setattr(StagingDatabase, "_opened", counting)
        target = Targetducklake(config={**lake.config(), "batch_size_rows": 50})
        try:
            target.listen(file_input=io.StringIO(_messages(streams=5, records=120)))
        finally:
            target.target_connector.close()
        # 5 streams, 3 batches each (50, 50, 20 records), on one instance.
        assert len(instances) == 5 * 3
        assert len(set(instances)) == 1
        assert not target.staging_database.is_open
        for s in range(5):
            table = f"lake.s.t{s}"
            assert lake.query(f"SELECT count(*) FROM {table}") == [(120,)]  # noqa: S608
