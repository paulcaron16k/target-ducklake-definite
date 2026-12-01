"""Integer and boolean values in BATCH files, as on RECORD messages (DUCKLKD-177).

A value that lands, or fails, as a record's lands or fails the same from a
JSONL or Parquet file: integer text follows PostgreSQL's integer input, and
booleans the rule shared with map-conform. The cases are the RECORD tests'.
"""

from __future__ import annotations

import io
import json
import math
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from target_ducklake.target import Targetducklake
from tests.test_record_int_bool import (
    BOOLEAN_VALUES,
    INTEGER_TEXT,
    NOT_BOOLEAN_VALUES,
    NOT_INTEGER_TEXT,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from tests.catalogs import Lake


def _schema(v: dict[str, Any]) -> dict:
    return {
        "type": "SCHEMA",
        "stream": "t",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}, "v": v}},
        "key_properties": ["id"],
    }


def _listen(lake: Lake, messages: list[dict], **config: object) -> None:
    target = Targetducklake(config={**lake.config(), **config})
    try:
        target.listen(
            file_input=io.StringIO("".join(json.dumps(m) + "\n" for m in messages))
        )
    finally:
        target.target_connector.close()


def _json(value: object) -> str:
    """A value's JSON, a Decimal as the exact number it is."""
    return format(value, "f") if isinstance(value, Decimal) else json.dumps(value)


def _jsonl(tmp_path: Path, values: Sequence[object]) -> str:
    path = tmp_path / "v.jsonl"
    path.write_text(
        "".join(f'{{"id": {i}, "v": {_json(v)}}}\n' for i, v in enumerate(values))
    )
    return path.as_uri()


def _parquet(tmp_path: Path, values: Sequence[object], arrow: pa.DataType) -> str:
    path = tmp_path / "v.parquet"
    pq.write_table(
        pa.table({"id": list(range(len(values))), "v": pa.array(values, arrow)}), path
    )
    return path.as_uri()


def _batch(url: str, fmt: str) -> dict:
    return {
        "type": "BATCH",
        "stream": "t",
        "encoding": {"format": fmt, "compression": "none"},
        "manifest": [url],
    }


def _values(lake: Lake) -> list[object]:
    return [v for (v,) in lake.query("SELECT v FROM lake.s.t ORDER BY id")]


def _existing(lake: Lake, column: dict[str, Any]) -> None:
    """Create the table with ``v`` of the column's type, and drop its row."""
    _listen(
        lake, [_schema(column), {"type": "RECORD", "stream": "t", "record": {"id": -1}}]
    )
    lake.query("DELETE FROM lake.s.t")


STRING = {"type": "string"}
INTEGER = {"type": "integer"}
BOOLEAN = {"type": "boolean"}

TEXTS = [text for text, _ in INTEGER_TEXT]
NUMBERS = [number for _, number in INTEGER_TEXT]


class TestIntegerText:
    """PostgreSQL's integer text, into new and existing integer columns."""

    @pytest.mark.parametrize("fmt", ["jsonl", "parquet"])
    @pytest.mark.parametrize(
        ("declared", "existing"),
        [(INTEGER, None), (STRING, INTEGER)],
        ids=["integer-property", "string-into-integer-column"],
    )
    def test_each_form_is_its_number(
        self,
        lake: Lake,
        tmp_path: Path,
        fmt: str,
        declared: dict,
        existing: dict | None,
    ) -> None:
        """``0o17``, `` -7 ``, ``0x_1F`` and the rest, as a record reads them."""
        if existing is not None:
            _existing(lake, existing)
        url = (
            _jsonl(tmp_path, TEXTS)
            if fmt == "jsonl"
            else _parquet(tmp_path, TEXTS, pa.string())
        )
        _listen(lake, [_schema(declared), _batch(url, fmt)])
        assert _values(lake) == NUMBERS

    @pytest.mark.parametrize("text", NOT_INTEGER_TEXT)
    @pytest.mark.parametrize("checking", ["permissive", "strict"])
    def test_other_text_fails(
        self, lake: Lake, tmp_path: Path, text: str, checking: str
    ) -> None:
        """``7.0``, ``1e3``, ``1__0``: refused whatever value_type_checking says."""
        url = _jsonl(tmp_path, [text])
        with pytest.raises(
            ValueError,
            match=r"record 1, column 'v': value .* can't be loaded as BIGINT, so "
            r"the file wasn't loaded: integer text is",
        ):
            _listen(
                lake,
                [_schema(INTEGER), _batch(url, "jsonl")],
                value_type_checking=checking,
            )

    def test_existing_column_refuses_other_text(
        self, lake: Lake, tmp_path: Path
    ) -> None:
        """A string property of an existing BIGINT column, refused as a record's."""
        _existing(lake, INTEGER)
        url = _parquet(tmp_path, ["7.0"], pa.string())
        with pytest.raises(ValueError, match="row 1, column 'v': value '7.0'"):
            _listen(lake, [_schema(STRING), _batch(url, "parquet")])

    @pytest.mark.parametrize(
        "text", ["9223372036854775808", "0x8000000000000000", "-0x8000000000000001"]
    )
    def test_out_of_range_fails(self, lake: Lake, tmp_path: Path, text: str) -> None:
        """Past a BIGINT's range, however it is written."""
        url = _jsonl(tmp_path, [text])
        with pytest.raises(ValueError, match="can't be loaded as BIGINT"):
            _listen(lake, [_schema(INTEGER), _batch(url, "jsonl")])

    def test_the_range_ends(self, lake: Lake, tmp_path: Path) -> None:
        """BIGINT's extremes in every base, and a long run of leading zeros."""
        texts = [
            "-9223372036854775808",
            "0x7FFFFFFFFFFFFFFF",
            "-0x8000000000000000",
            "0o777777777777777777777",
            "0b" + "0" * 200 + "1",
        ]
        url = _jsonl(tmp_path, texts)
        _listen(lake, [_schema(INTEGER), _batch(url, "jsonl")])
        assert _values(lake) == [-(2**63), 2**63 - 1, -(2**63), 2**63 - 1, 1]

    def test_json_numbers_are_as_before(self, lake: Lake, tmp_path: Path) -> None:
        """A JSON number is cast: 7.5 rounds, with a warning, as a record's."""
        url = _jsonl(tmp_path, [7, Decimal("7.5")])
        _listen(lake, [_schema(INTEGER), _batch(url, "jsonl")])
        assert _values(lake) == [7, 8]

    def test_a_struct_field_and_a_list_element(
        self, lake: Lake, tmp_path: Path
    ) -> None:
        """At any depth, as a record's."""
        declared = {
            "type": "object",
            "properties": {"n": INTEGER, "l": {"type": "array", "items": INTEGER}},
        }
        url = _jsonl(tmp_path, [{"n": "0o17", "l": [" 0X1F ", "-0b101"]}])
        _listen(lake, [_schema(declared), _batch(url, "jsonl")], nested_types="native")
        assert lake.query("SELECT v.n, v.l FROM lake.s.t") == [(15, [31, -5])]


def _parquet_booleans(values: list[object]) -> tuple[list[object], pa.DataType]:
    """The values one Parquet column can hold: text, or numbers as doubles."""
    if all(isinstance(v, str) for v in values):
        return values, pa.string()
    return [float(v) for v in values], pa.float64()  # type: ignore[arg-type]


class TestBooleans:
    """One rule, as a record's: the words, then a number true above 0."""

    @pytest.mark.parametrize(
        ("declared", "existing"),
        [(BOOLEAN, None), (STRING, BOOLEAN), ({"type": "number"}, BOOLEAN)],
        ids=["boolean-property", "string-into-boolean", "number-into-boolean"],
    )
    def test_jsonl_values(
        self,
        lake: Lake,
        tmp_path: Path,
        declared: dict,
        existing: dict | None,
    ) -> None:
        """Every value the record tests read, as they read it."""
        kinds: dict[str, type | tuple[type, ...]] = {
            "string": str,
            "number": (int, float, Decimal),
        }
        cases = [
            (v, b)
            for v, b in BOOLEAN_VALUES
            if declared is BOOLEAN
            or (isinstance(v, kinds[declared["type"]]) and not isinstance(v, bool))
        ]
        if existing is not None:
            _existing(lake, existing)
        url = _jsonl(tmp_path, [v for v, _ in cases])
        _listen(lake, [_schema(declared), _batch(url, "jsonl")])
        assert _values(lake) == [b for _, b in cases]

    @pytest.mark.parametrize("kind", ["text", "number"])
    def test_parquet_values(self, lake: Lake, tmp_path: Path, kind: str) -> None:
        """A Parquet string or double column, by the same rule."""
        cases = [
            (v, b)
            for v, b in BOOLEAN_VALUES
            if not isinstance(v, bool) and isinstance(v, str) == (kind == "text")
        ]
        values, arrow = _parquet_booleans([v for v, _ in cases])
        url = _parquet(tmp_path, values, arrow)
        _listen(lake, [_schema(BOOLEAN), _batch(url, "parquet")])
        assert _values(lake) == [b for _, b in cases]

    @pytest.mark.parametrize(
        "value",
        [
            v
            for v in NOT_BOOLEAN_VALUES
            if not (isinstance(v, float | Decimal) and math.isnan(v))
        ],
        ids=repr,
    )
    def test_other_jsonl_values_fail(
        self, lake: Lake, tmp_path: Path, value: object
    ) -> None:
        """Named with the rule, as a record's are."""
        url = _jsonl(tmp_path, [value])
        with pytest.raises(ValueError, match="can't be loaded as BOOLEAN"):
            _listen(lake, [_schema(BOOLEAN), _batch(url, "jsonl")])

    def test_a_parquet_nan_fails(self, lake: Lake, tmp_path: Path) -> None:
        """NaN is neither true nor false."""
        url = _parquet(tmp_path, [math.nan], pa.float64())
        with pytest.raises(ValueError, match="row 1, column 'v': value 'nan'"):
            _listen(lake, [_schema(BOOLEAN), _batch(url, "parquet")])

    def test_tiny_number_text_is_exact(self, lake: Lake, tmp_path: Path) -> None:
        """Greater than 0, however small: decided on the text, not a double.

        A JSON number is read as a double (``1e-400`` is 0), as for any
        number column: send such numbers as text.
        """
        url = _jsonl(tmp_path, ["1e-400", "-1e-400"])
        _listen(lake, [_schema(BOOLEAN), _batch(url, "jsonl")])
        assert _values(lake) == [True, False]
