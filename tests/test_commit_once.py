"""A retried data commit is applied at most once (DUCKLKD-171).

``execute`` runs a data commit's whole ``BEGIN … COMMIT`` script again after a
transient error. When the error hid a commit that landed (the connection
dropped after the catalog committed), running it again would append its rows
a second time. Each commit carries a ``commit_id``; a retry looks for it first.
"""

from __future__ import annotations

import io
import json
import logging
from typing import TYPE_CHECKING

import duckdb
import pytest

from target_ducklake import connector as connector_module
from target_ducklake.connector import DuckLakeConnector
from target_ducklake.target import Targetducklake

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from tests.catalogs import Lake

RECORDS = [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]


def _messages(*, keys: list[str] | None) -> str:
    schema: dict = {
        "type": "SCHEMA",
        "stream": "t",
        "schema": {
            "type": "object",
            "properties": {"id": {"type": "integer"}, "v": {"type": "string"}},
        },
    }
    if keys is not None:
        schema["key_properties"] = keys
    messages: list[dict] = [schema]
    messages.extend({"type": "RECORD", "stream": "t", "record": r} for r in RECORDS)
    return "".join(json.dumps(m) + "\n" for m in messages)


def _listen(lake: Lake, messages: str, **config: object) -> None:
    loader = Targetducklake(config={**lake.config(), **config})
    try:
        loader.listen(file_input=io.StringIO(messages))
    finally:
        loader.target_connector.close()


def _commits(lake: Lake) -> list[dict]:
    rows = lake.query(
        "SELECT commit_extra_info FROM lake.snapshots() "
        "WHERE author = 'target-ducklake' ORDER BY snapshot_id"
    )
    return [json.loads(info) for (info,) in rows]


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """The retry's backoff, skipped."""
    monkeypatch.setattr(connector_module.time, "sleep", lambda _s: None)


@pytest.fixture
def warnings(caplog: pytest.LogCaptureFixture) -> Iterator[pytest.LogCaptureFixture]:
    """The connector's warnings, caught on its own logger."""
    logger = logging.getLogger(connector_module.__name__)
    logger.addHandler(caplog.handler)
    caplog.handler.setLevel(logging.WARNING)
    try:
        yield caplog
    finally:
        logger.removeHandler(caplog.handler)


def _fail_first_commit(
    monkeypatch: pytest.MonkeyPatch, *, after: bool, failures: int = 1
) -> list[str]:
    """Fail the first data commit with an IO error, ``after`` it ran or before.

    Returns the commit scripts run, retries included.
    """
    real: Callable = DuckLakeConnector._execute_once  # noqa: SLF001
    scripts: list[str] = []
    left = [failures]

    def flaky(
        self: DuckLakeConnector, query: str, parameters: object
    ) -> duckdb.DuckDBPyConnection:
        if "set_commit_message" not in query:
            return real(self, query, parameters)
        scripts.append(query)
        if left[0] == 0:
            return real(self, query, parameters)
        left[0] -= 1
        if after:
            real(self, query, parameters)
        msg = "SSL connection has been closed unexpectedly"
        raise duckdb.IOException(msg)

    monkeypatch.setattr(DuckLakeConnector, "_execute_once", flaky)
    return scripts


class TestRetriedCommit:
    """An IO error at a data commit, then the retry."""

    def test_an_append_that_landed_is_not_applied_again(
        self,
        lake: Lake,
        monkeypatch: pytest.MonkeyPatch,
        warnings: pytest.LogCaptureFixture,
    ) -> None:
        """The rows once, one snapshot, and a warning; the script ran once."""
        scripts = _fail_first_commit(monkeypatch, after=True)
        _listen(lake, _messages(keys=None))
        assert lake.query("SELECT id, v FROM lake.s.t ORDER BY id") == [
            (1, "a"),
            (2, "b"),
        ]
        (commit,) = _commits(lake)
        assert len(scripts) == 1
        assert commit["commit_id"] in scripts[0]
        assert f"Commit {commit['commit_id']} landed before the error" in warnings.text

    def test_an_append_that_did_not_land_is_retried(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The same script, same commit id, run again: the rows once."""
        scripts = _fail_first_commit(monkeypatch, after=False)
        _listen(lake, _messages(keys=None))
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(2,)]
        (commit,) = _commits(lake)
        assert scripts == [scripts[0], scripts[0]]
        assert commit["commit_id"] in scripts[0]

    def test_two_failures_then_the_landed_commit_is_found(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Not landed, then landed and hidden: the third attempt finds it."""
        real: Callable = DuckLakeConnector._execute_once  # noqa: SLF001
        runs: list[str] = []

        def flaky(
            self: DuckLakeConnector, query: str, parameters: object
        ) -> duckdb.DuckDBPyConnection:
            if "set_commit_message" not in query:
                return real(self, query, parameters)
            runs.append(query)
            if len(runs) == 2:  # noqa: PLR2004 (the second attempt lands)
                real(self, query, parameters)
            if len(runs) <= 2:  # noqa: PLR2004
                msg = "SSL connection has been closed unexpectedly"
                raise duckdb.IOException(msg)
            return real(self, query, parameters)

        monkeypatch.setattr(DuckLakeConnector, "_execute_once", flaky)
        _listen(lake, _messages(keys=None))
        assert len(runs) == 2  # noqa: PLR2004
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(2,)]
        assert len(_commits(lake)) == 1

    @pytest.mark.parametrize("keys", [["id"], None], ids=["merge", "append"])
    def test_every_data_commit_has_its_own_id(
        self, lake: Lake, keys: list[str] | None
    ) -> None:
        """A batch per record: two commits, two ids."""
        _listen(lake, _messages(keys=keys), batch_size_rows=1)
        ids = [commit["commit_id"] for commit in _commits(lake)]
        assert len(ids) == len(set(ids)) == 2  # noqa: PLR2004

    def test_an_overwrite_that_landed_is_not_applied_again(
        self, lake: Lake, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The replace at the stream's end: one snapshot."""
        scripts = _fail_first_commit(monkeypatch, after=True)
        _listen(lake, _messages(keys=["id"]), load_method="overwrite")
        assert lake.query("SELECT count(*) FROM lake.s.t") == [(2,)]
        assert len(_commits(lake)) == 1
        assert len(scripts) == 1


def test_an_untagged_commit_has_no_id_to_look_for() -> None:
    """A connector a test drives without tagging retries as before."""
    connector = DuckLakeConnector.__new__(DuckLakeConnector)
    connector.catalog_name = "lake"
    connector.run_id = None
    sent: list[tuple[str, ...]] = []

    def execute(*args: str) -> None:
        sent.append(args)

    connector.execute = execute  # type: ignore[method-assign, assignment]
    connector._commit(None, "DELETE FROM t;")  # noqa: SLF001
    assert sent == [("BEGIN TRANSACTION;\nDELETE FROM t;\nCOMMIT;",)]
