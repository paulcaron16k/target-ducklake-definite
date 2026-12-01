"""ducklake target sink class, which handles writing streams."""

from __future__ import annotations

import contextlib
import copy
import os
import shutil
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
from singer_sdk import Target
from singer_sdk.helpers._compat import (
    date_fromisoformat,
    datetime_fromisoformat,
    time_fromisoformat,
)
from singer_sdk.helpers._typing import (
    DatetimeErrorTreatmentEnum,
    get_datelike_property_type,
    handle_invalid_timestamp_in_record,
)
from singer_sdk.sinks import SQLSink
from singer_sdk.sinks.core import JSONSchemaValidator

from target_ducklake.batch_files import (
    BatchColumn,
    StagingContext,
    StagingDatabase,
    stage_batch,
    stage_records,
)
from target_ducklake.collisions import TableWriter
from target_ducklake.conform import (
    conform_name,
    conform_names,
    describe_renames,
    fold_case,
    is_lossy,
)
from target_ducklake.connector import (
    DELETED_AT_COLUMN,
    SINGER_DECIMAL_FORMAT,
    VERSION_COLUMN,
    DuckLakeConnector,
    DuckLakeConnectorError,
    StagedFile,
)
from target_ducklake.flatten import (
    decode_json_text,
    flatten_schema,
    flattened_paths,
    json_text_rule,
    nullable_choices,
    truncate_column_names,
)
from target_ducklake.insert_casts import insert_cast, is_timestamptz
from target_ducklake.layout import (
    LayoutError,
    conformed_name_hint,
    overrides_append,
    resolve_conform_column_names,
    resolve_date_time_type,
    resolve_delete_marked,
    resolve_inlining,
    resolve_key_properties,
    resolve_layout,
    resolve_load_method,
    resolve_nested_types,
)
from target_ducklake.parquet_utils import (
    STRICT,
    date_time_paths,
    is_nested_type,
    nested_leaf_paths,
    staging_type,
)
from target_ducklake.provenance import (
    ACTIVATE_VERSION,
    FLUSH_INLINED_DATA,
    FULL_REFRESH,
    CommitProvenance,
)
from target_ducklake.record_lines import (
    LineColumn,
    RecordLines,
    ValueRules,
    sent_form,
    value_rules,
)
from target_ducklake.type_hints import declares_base64_binary
from target_ducklake.type_source import (
    Coercer,
    TypeSource,
    declared_schema,
    resolve_type_source,
)

if TYPE_CHECKING:
    import re
    from collections.abc import Callable, Iterator, Mapping

    from singer_sdk.helpers._batch import BaseBatchFileEncoding

    from target_ducklake.batch_files import FoundValues
    from target_ducklake.collisions import TableClaims
    from target_ducklake.insert_casts import InsertCast
    from target_ducklake.write_completed import WriteLedger

# The singer-sdk's parser of each kind of date-like value
# (``Sink._parse_timestamps_in_record``).
_DATE_PARSERS: dict[str, Callable[[str], object]] = {
    "date-time": datetime_fromisoformat,
    "date": date_fromisoformat,
    "time": time_fromisoformat,
}

# DuckDB's rows per row group, the unit its threads work on.
_ROW_GROUP_SIZE = 122_880

# Records per batch (DUCKLKD-92): the singer-sdk's batch_size_rows, as in
# target-iceberg, else this target's older max_batch_size, else the default.
BATCH_SIZE_KEY = "batch_size_rows"
LEGACY_BATCH_SIZE_KEY = "max_batch_size"
BATCH_SIZE_DEFAULT = 10000


def batch_size(config: Mapping[str, Any]) -> int:
    """Records per batch: ``batch_size_rows``, else ``max_batch_size``, else 10000.

    The target checks both at startup and reports ``max_batch_size``, which is
    deprecated.
    """
    for key in (BATCH_SIZE_KEY, LEGACY_BATCH_SIZE_KEY):
        if config.get(key) is not None:
            return int(config[key])
    return BATCH_SIZE_DEFAULT


def _stream_keys(
    target: Target,
    stream_name: str,
    schema: dict,
    declared: Sequence[str] | None,
) -> Sequence[str] | None:
    """The stream's key properties: configured ones, else those its tap declares.

    ``key_properties`` in ``stream_overrides``/``stream_defaults``
    (DUCKLKD-41) replaces the tap's, for a tap that declares none or the
    wrong ones. They are taken before the sink exists, so everything keyed
    (merge, dedup, deletes) uses them. With ``conform_column_names`` on, a
    configured key may name a property by its conformed name too (a config
    shared with target-iceberg does); it is taken as the property's own
    name, which records carry.

    Raises:
        LayoutError: If a configured key isn't a property of the stream.
    """
    configured = resolve_key_properties(target.config, stream_name)
    if configured is None:
        return declared
    properties = _property_names(target, stream_name, schema)
    if missing := [key for key in configured if key not in properties]:
        msg = (
            f"stream {stream_name!r}: key_properties {missing} are not properties "
            f"of the stream (it has {sorted(set(properties.values()))})."
            f"{conformed_name_hint(missing, properties)}"
        )
        raise LayoutError(msg)
    if len({properties[key] for key in configured}) != len(configured):
        msg = (
            f"stream {stream_name!r}: key_properties {configured} name a property "
            "twice, by its own and its conformed name."
        )
        raise LayoutError(msg)
    configured = [properties[key] for key in configured]
    if list(declared or ()) != configured:
        target.logger.info(
            "Stream %r: key properties %s, as configured, instead of %s from the tap.",
            stream_name,
            configured,
            list(declared or ()),
        )
    return configured


def _property_names(target: Target, stream_name: str, schema: dict) -> dict[str, str]:
    """The names a config may give the stream's properties, mapped to theirs.

    A property's own name, and with ``conform_column_names`` on its
    conformed name too, as a config shared with target-iceberg names it.
    """
    properties = {name: name for name in schema.get("properties") or {}}
    if resolve_conform_column_names(target.config, stream_name):
        for name in list(properties):
            properties.setdefault(conform_name(name), name)
    return properties


def _run_shared(
    target: object,
) -> tuple[WriteLedger | None, TableClaims | None, StagingDatabase | None]:
    """The target's objects its sinks share; each None when the target has none.

    The staging instance only when it is one: a stand-in target (a mock, in
    tests) stages each batch on a connection of its own.
    """
    staging = getattr(target, "staging_database", None)
    return (
        getattr(target, "write_ledger", None),
        getattr(target, "table_claims", None),
        staging if isinstance(staging, StagingDatabase) else None,
    )


def _stream_type_source(
    target: Target, stream_name: str, schema: dict
) -> TypeSource | None:
    """The stream's ``type_source``, its columns named by the stream's properties.

    With ``conform_column_names`` on, a column may be given by its conformed
    name too, as for ``key_properties``; names the stream doesn't have are
    kept, for the sink to report.

    Raises:
        LayoutError: If two entries name one property, by its own and its
            conformed name.
    """
    type_source = resolve_type_source(target.config, stream_name)
    if type_source is None:
        return None
    properties = _property_names(target, stream_name, schema)
    columns = {
        properties.get(name, name): kind for name, kind in type_source.columns.items()
    }
    if len(columns) != len(type_source.columns):
        msg = (
            f"stream {stream_name!r}: type_source {sorted(type_source.columns)} "
            "names a property twice, by its own and its conformed name."
        )
        raise LayoutError(msg)
    return TypeSource(columns, type_source.on_error)


# DUCKLKD-137, DUCKLKD-142..145: why a property's column keeps its type when
# the stream declares another, and the fixes.
_NO_TYPE_CHANGE = (
    "DuckLake changes a column's type in place only to widen it (INTEGER to "
    "BIGINT, FLOAT to DOUBLE)."
)
_TYPE_CHANGE_FIXES = (
    "To load the values unchanged, declare each property as its column's type "
    "again (in the tap's schema, or with type_source), load the stream into a "
    "new table, or recreate the column as the declared type (drop the table, "
    "then load the stream in full)."
)
# How many of a column's values a message shows, and of each, how much.
_SAMPLE_VALUES = 3
_SAMPLE_LENGTH = 40


def _describe_casts(casts: Mapping[str, InsertCast]) -> str:
    """Columns and their two types, as ``'a' (BOOLEAN, declared BIGINT)``."""
    return ", ".join(
        f"{name!r} ({cast.column}, declared {cast.declared})"
        for name, cast in casts.items()
    )


def _cut(text: str) -> str:
    """Text for a message, cut to ``_SAMPLE_LENGTH`` characters."""
    return text if len(text) <= _SAMPLE_LENGTH else text[:_SAMPLE_LENGTH] + "..."


def _samples(values: list[str]) -> str:
    """Sampled values for a message, each quoted and cut."""
    return ", ".join(repr(_cut(value)) for value in values)


def _is_fractional(staged: pa.DataType) -> bool:
    """Whether a staging type holds fractions: a decimal or a float."""
    return pa.types.is_decimal(staged) or pa.types.is_floating(staged)


def _declares_container(prop: dict) -> bool:
    """Whether a flattened column's property is declared an object or array."""
    types = prop.get("type") or []
    types = [types] if isinstance(types, str) else types
    return "object" in types or "array" in types


class ducklakeSink(SQLSink):
    """ducklake target sink class."""

    connector_class = DuckLakeConnector

    # The rows of the batches this sink loaded into the table; None once a
    # batch's rows couldn't be counted (set in __init__).
    _loaded_rows: int | None

    # Set when the tap's own SCHEMA declares _sdc_deleted_at. A class-level
    # default: the SDK strips metadata columns inside Sink.__init__, before
    # this class's __init__ body runs.
    _tap_declares_deletions: bool = False

    # Properties whose columns the table has as another type, mapped to the
    # INSERT's cast; each batch's values are checked to cast (DUCKLKD-137,
    # DUCKLKD-142). Set in setup; a class-level default, read-only, for a
    # sink never set up.
    _cast_on_insert: Mapping[str, InsertCast] = MappingProxyType({})

    # The date-like properties whose text a record's line holds as sent, in
    # the forms record_lines.sent_form gives for their columns' types
    # (DUCKLKD-157). Set in setup; a class-level default, read-only, for a
    # sink never set up, whose date-like values are all parsed.
    _sent_forms: Mapping[str, re.Pattern[str]] = MappingProxyType({})

    def _remove_sdc_metadata_from_schema(self) -> None:
        """Strip the SDK's metadata columns, but keep a tap's ``_sdc_deleted_at``.

        Without ``add_record_metadata`` the SDK removes every ``_sdc_*``
        column. The others are its own bookkeeping, but a log-based CDC tap
        declares ``_sdc_deleted_at`` itself: it is how the tap reports a
        delete. Removing it lost every delete without a trace, so it is kept,
        as target-iceberg keeps it (DUCKLKD-23); ``delete_rows_with_deleted_at``
        then deletes the rows it marks.
        """
        properties = self.schema.get("properties") or {}
        declared = properties.get(DELETED_AT_COLUMN)
        super()._remove_sdc_metadata_from_schema()
        if declared is not None:
            properties[DELETED_AT_COLUMN] = declared
            self._tap_declares_deletions = True

    def _remove_sdc_metadata_from_record(self, record: dict) -> None:
        """Strip the SDK's metadata values, keeping a tap-declared ``_sdc_deleted_at``.

        A record without it is a live row: the value is None.
        """
        deleted_at = record.get(DELETED_AT_COLUMN)
        super()._remove_sdc_metadata_from_record(record)
        if self._tap_declares_deletions:
            record[DELETED_AT_COLUMN] = deleted_at

    def __init__(
        self,
        target: Target,
        stream_name: str,
        schema: dict,
        key_properties: Sequence[str] | None,
        connector: DuckLakeConnector | None = None,
    ) -> None:
        # type_source (DUCKLKD-43) declares its columns' types before the SDK
        # builds its validator from the schema, and before it is flattened.
        type_source = _stream_type_source(target, stream_name, schema)
        typed = schema if type_source is None else declared_schema(schema, type_source)
        super().__init__(
            target,
            stream_name,
            typed,
            _stream_keys(target, stream_name, schema, key_properties),
            connector=connector,
        )
        # The tap's own schema, which the SDK compares a repeated SCHEMA
        # message with to decide whether the stream needs a new sink.
        self.original_schema = copy.deepcopy(schema)
        self._coercer = self._type_source_coercer(type_source, schema)

        self.base_temp_file_dir = self.config.get("temp_file_dir", "temp_files/")
        self.temp_file_dir = os.path.join(
            self.base_temp_file_dir, f"{_path_safe(self.stream_name)}_{uuid.uuid4()}"
        )
        self.files_saved = 0
        # Overwrite: each batch's parquet file and the keys it is unique by,
        # loaded together at clean_up, and every column they hold (batches
        # staged before a SCHEMA change have their own schema's and keys:
        # DUCKLKD-124, DUCKLKD-136).
        self._staged_files: list[StagedFile] = []
        self._staged_file_columns: list[str] = []
        # ACTIVATE_VERSION: the table versions of the records received, and
        # the versions already announced by an earlier ACTIVATE_VERSION.
        self._versions_received: set[int] = set()
        self._versions_announced: set[int] = set()
        self.convert_tz_to_utc = self.config.get("convert_tz_to_utc", False)

        # NOTE: we probably don't need all this logging, but useful for debugging while target is in development
        # Log original schema for debugging
        self.logger.info(f"Original schema for stream '{stream_name}': {self.schema}")

        # Create pyarrow and Ducklake schemas
        self.flatten_max_level = self.config.get("flatten_max_level", 0)
        self.auto_cast_timestamps = self.config.get("auto_cast_timestamps", False)
        # STRUCT and LIST columns for shaped objects and arrays, or JSON text.
        self.nested_types = resolve_nested_types(self.config, self.stream_name)
        self.flatten_schema = flatten_schema(
            self.schema,
            max_level=self.flatten_max_level,
            auto_cast_timestamps=self.auto_cast_timestamps,
            nested=self.nested_types == "native",
        )
        # Where records hold JSON text for an object or array (DUCKLKD-123),
        # by the records' own property names; None when nowhere.
        self._json_text_rule = json_text_rule(self.schema)
        # The date-like properties' kinds ('date-time', 'date' or 'time'), as
        # the singer-sdk reads them for each record (_sent_forms has the
        # forms of their text that lines hold as sent).
        self._date_kinds = {
            name: kind
            for name, prop in self.schema["properties"].items()
            if isinstance(prop, dict) and (kind := get_datelike_property_type(prop))
        }
        # Log flattened schema for debugging
        self.logger.info(
            f"Flattened schema for stream '{stream_name}': {self.flatten_schema}"
        )

        # Flattened names mapped to the column names they are loaded as, for
        # the names conformed or truncated (see _rename_columns).
        self._column_name_mapping: dict[str, str] = {}
        # Other names a config may use for a renamed column: conformed names
        # that were then truncated.
        self._column_aliases: dict[str, str] = {}
        # Conformed columns mapped to the names they have with the setting off.
        self._unconformed_columns: dict[str, str] = {}
        self._rename_columns()

        # The column type of unhinted date-time properties, for this stream.
        self.date_time_type = resolve_date_time_type(self.config, self.stream_name)
        self.ducklake_schema = self.connector.json_to_ducklake_schema(
            self.flatten_schema, self.date_time_type, self.nested_types
        )
        # Staged at the columns' own types, so every value they hold stages;
        # setup puts an existing column's type in where it must
        # (_staged_columns).
        self.staged_columns = self.ducklake_schema
        # Log the ducklake schema for debugging
        self.logger.info(
            f"DuckLake schema for stream '{stream_name}': {self.ducklake_schema}"
        )

        # Partition keys and sort order (stream_defaults / stream_overrides,
        # table_config, or the older partition_fields), checked against the
        # stream's columns.
        self.layout = resolve_layout(
            self.config,
            self.stream_name,
            [column["name"] for column in self.ducklake_schema],
            self.logger,
            # Only table_config needs the target table; deriving it raises for
            # a stream without a schema name, which may not be needed yet.
            table=(
                (self.target_schema, self.target_table)
                if self.config.get("table_config")
                else None
            ),
            # A shared config names columns by the tap's names or the
            # conformed ones, in full; Postgres catalogs truncate.
            aliases={**self._column_aliases, **self._column_name_mapping},
        )

        # stream_overrides, stream_defaults, the top-level setting, or merge.
        self.load_method = resolve_load_method(self.config, self.stream_name)

        # Determine if table should be overwritten. overwrite_if_no_pk
        # overrides load_method, except an append set in the stream's own
        # stream_overrides entry.
        if (
            not self.key_properties
            and self.config.get("overwrite_if_no_pk", False)
            and not overrides_append(self.config, self.stream_name)
        ):
            self.logger.info(
                f"Load method is overwrite for {self.stream_name}: no key properties and overwrite_if_no_pk is True"
            )
            self.should_overwrite_table = True
        elif self.load_method == "overwrite":
            self.logger.info(f"Load method is overwrite for {self.stream_name}")
            self.should_overwrite_table = True
        else:
            self.logger.info(
                f"Load method is {self.load_method} for {self.stream_name}"
            )
            self.should_overwrite_table = False
        # Whether this sink still owes the table its replace: until it is
        # committed, or passed on to the sink rebuilt for a new SCHEMA.
        self._overwrite_pending = self.should_overwrite_table
        # Whether batches are staged for a replace rather than loaded: an
        # overwrite's, and those of a sink an overwrite replaces (see
        # stage_for_overwrite).
        self._stages_batches = self.should_overwrite_table
        # The batches this sink loaded into the table, and their rows.
        self._loaded_batches = self._loaded_rows = 0
        self.delete_marked = self._resolve_delete_marked()
        # What records' values become in their lines (record_lines.value_rules);
        # set in setup, once the table's own column types are known.
        self._value_rules: Mapping[str, ValueRules] = {}
        # Data inlining (DUCKLKD-39): as configured, and as applied to the
        # table in setup (kept off for a table with nested columns).
        self.inlining = resolve_inlining(self.config, self.stream_name)
        self._inlining_limit = 0
        # What the run's sinks share, each None without the target's (a sink
        # built on its own, as in unit tests): its record of commits, for
        # writeCompleted events (DUCKLKD-86; None when they are off), the
        # tables its streams load (DUCKLKD-44), and its one DuckDB instance
        # for staging records (DUCKLKD-164; without it, each batch stages on
        # a connection of its own).
        self._write_ledger, self._table_claims, self._staging_database = _run_shared(
            target
        )
        # Drains the sink this one replaces for a new SCHEMA (DUCKLKD-124):
        # drain_replaced_sink(stream, for_overwrite=...); None without the
        # target's.
        self._drain_replaced: Callable[..., None] | None = getattr(
            target, "drain_replaced_sink", None
        )

    def _type_source_coercer(
        self, type_source: TypeSource | None, schema: dict
    ) -> Coercer | None:
        """The stream's type_source converter, or None when nothing is typed.

        Typed columns the stream doesn't have are reported and left out: a
        type_source in stream_defaults names the columns of several streams.
        """
        if type_source is None:
            return None
        properties = schema.get("properties") or {}
        if absent := sorted(set(type_source.columns) - set(properties)):
            self.logger.warning(
                "Stream %r has no properties %s, which its type_source types.",
                self.stream_name,
                absent,
            )
        present = {
            name: declared
            for name, declared in type_source.columns.items()
            if name in properties
        }
        if not present:
            return None
        return Coercer(
            self.stream_name,
            TypeSource(present, type_source.on_error),
            strict=self.config.get("value_type_checking") == STRICT,
            logger=self.logger,
            # The records' own key names: the coercer runs before renaming.
            key_columns=frozenset(key.lower() for key in self._key_properties),
        )

    def _validate_and_parse(self, record: dict) -> dict:
        """Convert the type_source columns, then validate and parse as the SDK does.

        The SDK validates a record, and parses its date-times, before any
        other hook sees it, against the schema whose typed columns were
        declared their types; so values are converted here, in place.

        Raises:
            CoercionError: For a value that isn't its declared type, when the
                stream's on_error is raise.
        """
        if self._coercer is not None:
            self._coercer.coerce(record)
        return super()._validate_and_parse(record)

    def _parse_timestamps_in_record(
        self,
        record: dict,
        schema: dict,
        treatment: DatetimeErrorTreatmentEnum,
    ) -> None:
        """Parse the record's date-like values as the singer-sdk does; keep some text.

        Each date-like value is parsed by the SDK's parser, and a value it
        can't parse is treated as the SDK treats it (the target's treatment
        fails the run, naming the value and the property); a property the
        schema doesn't have is warned of, as the SDK warns. A value whose
        text is in a form its column reads alike (``_sent_forms``) is kept
        as that text, which its line holds as sent and DuckDB reads at
        staging; any other is replaced by the parsed value, as before
        (DUCKLKD-157). The SDK's own loop looked up every property's schema
        for every record, and the line then wrote the parsed value back to
        text: together about a sixth of a short record's time. Here only the
        date-like properties are visited (``_date_kinds``, from the sink's
        schema, which the SDK passes as ``schema``).
        """
        properties = schema["properties"]
        if not record.keys() <= properties.keys():
            for key, value in record.items():
                if key not in properties and value is not None:
                    self.logger.warning("No schema for record field '%s'", key)
        for key, kind in self._date_kinds.items():
            value = record.get(key)
            if value is None:
                continue
            try:
                parsed = _DATE_PARSERS[kind](value)
            except ValueError as error:
                # An error fails the run, naming the record's first such value.
                failed = (key, kind, value, error)
                name, name_kind, invalid, why = (
                    self._first_unparsed(record, failed)
                    if treatment == DatetimeErrorTreatmentEnum.ERROR
                    else failed
                )
                record[name] = handle_invalid_timestamp_in_record(
                    record, [name], invalid, name_kind, why, treatment, self.logger
                )
                continue
            sent = self._sent_forms.get(key)
            if sent is None or sent.fullmatch(value) is None:
                record[key] = parsed

    def _first_unparsed(
        self, record: dict, failed: tuple[str, str, Any, ValueError]
    ) -> tuple[str, str, Any, ValueError]:
        """The record's first date-like value, in its own order, that doesn't parse.

        As the singer-sdk visits them, so a record with two such values
        fails naming the same one. Called once ``failed`` (its property,
        kind, value and error) has failed, which it is if none comes first.
        """
        for key, value in record.items():
            kind = self._date_kinds.get(key)
            if kind is None or value is None:
                continue
            try:
                _DATE_PARSERS[kind](value)
            except ValueError as ex:
                return key, kind, value, ex
        return failed

    def _resolve_delete_marked(self) -> bool:
        """Whether records with ``_sdc_deleted_at`` set delete their key's row.

        From ``delete_rows_with_deleted_at`` (DUCKLKD-23). A stream that
        doesn't have the column (the tap doesn't declare it and
        ``add_record_metadata`` is off) has nothing marked: it warns and
        loads as before. A stream without key properties can't say which row
        a delete is for, so it is refused, unless it overwrites the table,
        where a marked record is simply left out.

        Raises:
            ValueError: If the setting is on for a stream without key
                properties that doesn't overwrite.
        """
        if not resolve_delete_marked(self.config, self.stream_name):
            if self._tap_declares_deletions:
                self.logger.info(
                    "Stream %r declares %s: deleted records are loaded as rows "
                    "with it set, not deleted. Set delete_rows_with_deleted_at to "
                    "delete them.",
                    self.stream_name,
                    DELETED_AT_COLUMN,
                )
            return False
        if DELETED_AT_COLUMN not in self.flatten_schema:
            self.logger.warning(
                "delete_rows_with_deleted_at is on for stream %r, but it has no "
                "%s column (the tap doesn't declare it, and add_record_metadata "
                "is off), so no record is marked deleted.",
                self.stream_name,
                DELETED_AT_COLUMN,
            )
            return False
        if not self.key_properties and not self.should_overwrite_table:
            msg = (
                f"stream {self.stream_name!r}: delete_rows_with_deleted_at needs "
                "key properties to tell which row a deleted record is for. Declare "
                "key properties, or turn the setting off for this stream."
            )
            raise ValueError(msg)
        return True

    def get_validator(self) -> JSONSchemaValidator | None:
        """Validate records against the schema with anyOf/oneOf made nullable.

        See ``nullable_choices``. The SDK's default validates against
        ``self.schema`` itself, which stays exactly as the tap sent it.
        """
        if not self.validate_schema:
            return None
        return JSONSchemaValidator(
            nullable_choices(self.schema),
            validate_formats=self.validate_field_string_format,
        )

    @property
    def target_schema(self) -> str:
        """Get the target schema."""
        if self.config.get("default_target_schema"):
            # if default target schema is provided, use it
            self.logger.debug(
                f"Using provided default target schema {self.config.get('default_target_schema')}"
            )
            return self.config.get("default_target_schema")  # type: ignore
        # if no default target schema is provided, try to derive it from the stream name
        # only works for database extractors (eg public-users becomes public.users)
        stream_name_dict = stream_name_to_dict(self.stream_name)
        if stream_name_dict.get("schema_name") == "":
            msg = (
                f"Stream {self.stream_name!r} gives an empty schema name, as "
                "'-' separates a stream name's schema from its table. Set "
                "default_target_schema, or rename the stream with a stream map "
                "__alias__."
            )
            raise ValueError(msg)
        if stream_name_dict.get("schema_name"):
            if self.config.get("target_schema_prefix"):
                target_schema = f"{self.config.get('target_schema_prefix')}_{stream_name_dict.get('schema_name')}"
            else:
                target_schema = stream_name_dict.get("schema_name")
            self.logger.debug(
                f"Using derived target schema {target_schema} from stream name {self.stream_name}"
            )
            return target_schema
        raise ValueError(
            f"No schema name found for stream {self.stream_name} and no default target schema provided"
        )

    @property
    def target_table(self) -> str:
        """Get the target table."""
        table_name = stream_name_to_dict(self.stream_name)["table_name"]
        if not table_name:
            msg = (
                f"Stream {self.stream_name!r} gives an empty table name, as "
                "'-' separates a stream name's schema from its table. Rename the "
                "stream with a stream map __alias__."
            )
            raise ValueError(msg)
        return table_name

    @property
    def max_size(self) -> int:
        """Records to batch before ``is_full``: see ``batch_size``."""
        return batch_size(self.config)

    @property
    def key_properties(self) -> Sequence[str]:
        """The key columns: each key property by its column's name.

        The singer-sdk's ``SQLSink`` conforms its keys whether or not the
        columns are, so a key named ``Order ID`` was looked for as
        ``order_id`` in a table whose column is ``Order ID``. Here a key is
        renamed exactly as its column is (``_rename_columns``), and the
        records' own names stay in ``_key_properties``, which the singer-sdk
        checks every record against.
        """
        return [self._column_name_mapping.get(key, key) for key in self._key_properties]

    def _rename_columns(self) -> None:
        """Conform, then truncate, the flattened column names.

        Conformed with ``conform_column_names`` (DUCKLKD-87), as the
        singer-sdk's SQL targets and target-iceberg name columns; a name
        changed in a way that loses information is warned about. Truncated
        for a Postgres catalog, which caps identifiers at 63 characters
        (NAMEDATALEN) and otherwise causes DuckLake binder errors; see
        https://github.com/duckdb/ducklake/issues/619. The staging reads each
        column from its property's path (``_column_paths``).

        Raises:
            ConformedNameClashException: If two names conform to one column.
            ValueError: If a name conforms to the empty name, or two columns
                end up with names DuckDB can't tell apart.
        """
        flattened = list(self.flatten_schema)
        conformed: dict[str, str] = {}
        if resolve_conform_column_names(self.config, self.stream_name):
            conformed = conform_names(self.flatten_schema)
            if lossy := {old: new for old, new in conformed.items() if is_lossy(old)}:
                self.logger.warning(
                    "Stream %r: conforming these column names dropped characters "
                    "outside ASCII letters, digits, '_', '-', '.' and spaces, or "
                    "made a leading digit a letter: %s",
                    self.stream_name,
                    describe_renames(lossy),
                )
            if conformed:
                self.logger.info(
                    "Stream %r: conformed %d column name(s): %s",
                    self.stream_name,
                    len(conformed),
                    describe_renames(conformed),
                )
            self.flatten_schema = {
                conformed.get(name, name): prop
                for name, prop in self.flatten_schema.items()
            }

        self.flatten_schema, truncated = self._truncate_column_names(
            self.flatten_schema
        )
        if truncated:
            self.logger.info(
                "Truncated %d column name(s) to max length %d: %s",
                len(truncated),
                self.config.get("max_column_length", 63),
                truncated,
            )

        # The names the columns had with the setting off, for the check of
        # an existing table in setup.
        _, unconformed = self._truncate_column_names({n: {} for n in flattened})
        for name in flattened:
            new = conformed.get(name, name)
            column = truncated.get(new, new)
            if column != name:
                self._column_name_mapping[name] = column
            # A conformed name that was then truncated.
            if new not in (column, name):
                self._column_aliases[new] = column
            if name in conformed:
                self._unconformed_columns[column] = unconformed.get(name, name)
        self._check_distinct_columns()

    def _truncate_column_names(
        self, schema: dict[str, dict]
    ) -> tuple[dict[str, dict], dict[str, str]]:
        """``truncate_column_names`` on a Postgres catalog, else nothing changed."""
        max_length = self.config.get("max_column_length", 63)
        if self.config.get("catalog_type", "postgres") != "postgres" or max_length <= 0:
            return schema, {}
        return truncate_column_names(schema, max_length=max_length)

    def _check_distinct_columns(self) -> None:
        """Refuse two columns whose final names DuckDB can't tell apart.

        DuckDB folds the case of ASCII letters in identifiers, so ``Id`` and
        ``id`` are one column (``É`` and ``é`` are two); truncation's
        suffixes can also meet another name.

        Raises:
            ValueError: Naming the stream's properties that share a column.
        """
        sources = {new: old for old, new in self._column_name_mapping.items()}
        by_column: dict[str, list[str]] = {}
        for name in self.flatten_schema:
            by_column.setdefault(fold_case(name), []).append(sources.get(name, name))
        if clashes := {col: old for col, old in by_column.items() if len(old) > 1}:
            msg = (
                f"stream {self.stream_name!r}: properties that would share a "
                f"column (DuckDB column names ignore ASCII case): {clashes}. Rename "
                "one in the tap (or with a stream map)."
            )
            raise ValueError(msg)

    def table_writer(self, stream: str) -> TableWriter:
        """What ``stream``, loaded through this sink, does to the table.

        Args:
            stream: The stream as the tap names it; this sink's name is its
                stream map alias, which other streams may share.
        """
        full_refresh = None
        if self.should_overwrite_table:
            full_refresh = (
                "load_method overwrite"
                if self.load_method == "overwrite"
                else "overwrite_if_no_pk, as it has no key properties"
            )
        return TableWriter(
            stream=stream,
            sink=self.stream_name,
            schema=self.target_schema,
            table=self.target_table,
            keys=tuple(self.key_properties),
            load_method=self.applied_load_method,
            full_refresh=full_refresh,
            layout=self.layout,
            inlining_row_limit=(
                self.inlining.row_limit if self.inlining.row_limit_set else None
            ),
        )

    @property
    def retires_other_versions(self) -> bool:
        """Whether ACTIVATE_VERSION retires rows here (see ``activate_version``).

        It does unless records carry no version (``add_record_metadata`` is
        off) or the stream is an overwrite, which ignores versions.
        """
        return self.include_sdc_metadata_properties and not self.should_overwrite_table

    def setup(self) -> None:
        # A stream whose table another stream loads is checked before either
        # changes the table (DUCKLKD-44).
        if self._table_claims is not None:
            stream = self._table_claims.schema_stream or self.stream_name
            self._table_claims.claim(self.table_writer(stream))
        # A sink rebuilt for a new SCHEMA: the one it replaces loads the
        # records it holds into the table as they found it, or stages them
        # for this sink's replace (DUCKLKD-124).
        if self._drain_replaced is not None:
            self._drain_replaced(
                self.stream_name, for_overwrite=self.should_overwrite_table
            )
        # create the target schema if it doesn't exist
        self.connector.prepare_target_schema(target_schema_name=self.target_schema)
        # The table's columns before this run (empty for a new table), read
        # once for the checks and for prepare_table.
        existing = self.connector.existing_column_types(
            self.target_schema, self.target_table
        )
        self._check_partition_types(existing)
        self._check_conformed_columns(existing)
        self._check_nested_columns(existing)
        self._warn_json_text_keys(existing)

        # prepare the table
        table_types = self.connector.prepare_table(
            target_schema_name=self.target_schema,
            table_name=self.target_table,
            columns=self.ducklake_schema,
            layout=self.layout,
            existing_column_types=existing,
        )
        self._table_columns = list(table_types)
        # DuckDB matches identifiers case-insensitively, and the singer-sdk
        # lowercases key_properties while columns keep the property's case.
        self._table_types = {name.lower(): typ for name, typ in table_types.items()}
        self._check_blob_columns()
        self._check_type_source_columns()
        self.staged_columns = self._staged_columns(
            self.ducklake_schema, self._table_types, self.flatten_schema
        )
        self._cast_on_insert = self._columns_cast_on_insert(self.staged_columns)
        self._apply_inlining(table_types)
        paths = self._column_paths()
        self._sent_forms = self._date_forms_sent(paths)
        self._value_rules = value_rules(
            LineColumn(
                paths[column["name"]],
                column["name"],
                column["type"],
                _declares_container(self.flatten_schema.get(column["name"], {})),
                self._table_types.get(column["name"].lower(), ""),
            )
            for column in self.staged_columns
            if column["name"] in paths
        )

    def _date_forms_sent(
        self, paths: Mapping[str, tuple[str, ...]]
    ) -> dict[str, re.Pattern[str]]:
        """The forms of each date-like property's text that its line holds as sent.

        By its staged column's type and the table's (``sent_form``); a
        property without them has every value written as parsed.

        Args:
            paths: Each column's property path (``_column_paths``).
        """
        keys = {key.lower() for key in self.key_properties}
        forms = {}
        for column in self.staged_columns:
            path = paths.get(column["name"])
            if path is None or len(path) != 1 or path[0] not in self._date_kinds:
                continue
            name = column["name"].lower()
            form = sent_form(
                self._date_kinds[path[0]],
                [column["type"], self._table_types.get(name, column["type"])],
                key=name in keys,
            )
            if form is not None:
                forms[path[0]] = form
        return forms

    def _check_type_source_columns(self) -> None:
        """Fit the type_source columns to the types the table already has.

        - Under ``on_error: string`` the columns are text, so a raw value
          always fits. A table that already has one as another type can't
          hold such a value: the stream is refused before anything loads.
        - Otherwise, a column the table already has as VARCHAR isn't retyped
          (in place, the target only widens integer and floating-point
          columns), with a warning. Its values are still converted, so
          ``on_error`` applies, and stored as the text ``on_error: string``
          stores, so the column has one text form.

        Raises:
            LayoutError: Under ``on_error: string``, for a typed column the
                table has as a type other than text.
        """
        if self._coercer is None:
            return
        for name, declared in self._coercer.type_source.columns.items():
            column = self._column_name_mapping.get(name, name)
            table_type = self._table_types.get(column.lower())
            if table_type is None or declared.kind == "string":
                continue
            is_text = pa.types.is_string(staging_type(table_type))
            if self._coercer.keeps_text and not is_text:
                msg = (
                    f"stream {self.stream_name!r}: on_error is string, so column "
                    f"{column!r} must be text to keep a value that isn't "
                    f"{declared.kind}, but table {self.target_table} has it as "
                    f"{table_type}. Set on_error to raise or null for this stream, "
                    "or recreate the column as VARCHAR."
                )
                raise LayoutError(msg)
            if is_text and not self._coercer.keeps_text:
                self.logger.warning(
                    "Stream %r: type_source declares column %r %s, but table %s "
                    "already has it as %s, which isn't retyped in place. Its values "
                    "are converted, then stored as text. Recreate the column to "
                    "type it.",
                    self.stream_name,
                    column,
                    declared.kind,
                    self.target_table,
                    table_type,
                )
                self._store_as_text(name, column)

    def _store_as_text(self, name: str, column: str) -> None:
        """Load a typed property as text, into the table's VARCHAR column.

        Declared a string for validation and staging alike, and its converted
        values written as text by the coercer.
        """
        text = {"type": ["null", "string"]}
        self.schema["properties"][name] = dict(text)
        self.flatten_schema[column] = dict(text)
        self._validator = self.get_validator()
        if self._coercer is not None:
            self._coercer.store_as_text(name)

    def _apply_inlining(self, table_types: dict[str, str]) -> None:
        """Give the table the configured ``data_inlining_row_limit``.

        Kept at 0 for a table with a STRUCT or LIST column: DuckLake 1.5.2
        fails to read back inlined rows holding a TIMESTAMP, TIMESTAMPTZ,
        INTERVAL or UUID inside a STRUCT, or a JSON list (DUCKLKD-110). When
        inlining is turned off for a table, its inlined rows are flushed to
        Parquet first. The table's option is changed only when it differs.
        """
        wanted = self.inlining.row_limit
        nested = [name for name, typ in table_types.items() if is_nested_type(typ)]
        if wanted and nested:
            self.logger.warning(
                "Keeping data inlining off for table %s: its STRUCT or LIST "
                "column(s) %s can't always be read back inlined by DuckLake "
                "1.5.2 (DUCKLKD-110).",
                self.target_table,
                nested,
            )
            wanted = 0
        current = self.connector.table_inlining_limit(
            self.target_schema, self.target_table
        )
        if current != wanted:
            # The option first, so no writer inlines rows after the flush.
            self.connector.set_table_inlining_limit(
                self.target_schema, self.target_table, wanted
            )
            if not wanted:
                self._flush_turning_off(current)
        self._inlining_limit = wanted

    def _flush_turning_off(self, previous: int) -> None:
        """Flush the rows the table inlined while inlining was on.

        If the flush fails, the table's option goes back to ``previous`` before
        the error is raised, so the next run finds inlining still on and
        flushes again, rather than leaving the rows inlined for good.
        """
        try:
            if self.connector.inlined_row_count(self.target_schema, self.target_table):
                self._flush_inlined_data()
        except (duckdb.Error, DuckLakeConnectorError):
            self.connector.set_table_inlining_limit(
                self.target_schema, self.target_table, previous
            )
            raise

    def _flush_inlined_data_if_due(self) -> None:
        """Write the table's inlined rows to Parquet once there are enough.

        Run at the end of the stream, when inlining is on and
        ``inlined_data_flush_rows`` isn't 0, so inlined rows don't pile up in
        the catalog between maintenance runs. The stream's rows are committed
        by then, so a failed flush only warns: failing the run would hold
        back its STATE, and the next run would load the rows again. The rows
        stay inlined until a later flush.
        """
        threshold = self.inlining.flush_rows
        if not self._inlining_limit or not threshold:
            return
        try:
            inlined = self.connector.inlined_row_count(
                self.target_schema, self.target_table
            )
            if inlined >= threshold:
                self._flush_inlined_data()
        except (duckdb.Error, DuckLakeConnectorError) as error:
            self.logger.warning(
                "Couldn't flush the inlined rows of table %s to Parquet; they "
                "stay inlined until a later flush: %s",
                self.target_table,
                error,
            )

    def _check_conformed_columns(self, existing_types: Mapping[str, str]) -> None:
        """Refuse to conform a key column the table has by its old name.

        With ``conform_column_names`` turned on for an existing table, a
        renamed property is loaded into a new column. For a key that means
        a merge matches on the new, empty column: no old row is replaced, and
        every row is loaded again beside the old ones. A renamed non-key
        column only starts a new column, which is warned about.

        Raises:
            ValueError: For a key column the table has only by its old name.
        """
        if not self._unconformed_columns:
            return
        existing = {fold_case(name): name for name in existing_types}
        renamed = {
            existing[fold_case(old)]: new
            for new, old in self._unconformed_columns.items()
            if fold_case(old) in existing and fold_case(new) not in existing
        }
        if not renamed:
            return
        keys = {fold_case(key) for key in self.key_properties}
        if renamed_keys := {
            old: new for old, new in renamed.items() if fold_case(new) in keys
        }:
            msg = (
                f"stream {self.stream_name!r}: conform_column_names renames key "
                f"column(s) of the existing table {self.target_table!r}: "
                f"{describe_renames(renamed_keys)}. A merge would match on the "
                "new, empty column and load every row again beside the old ones. Turn "
                "conform_column_names off for this stream, or migrate the table "
                "first (rename the columns in the catalog)."
            )
            raise ValueError(msg)
        self.logger.warning(
            "Stream %r: conform_column_names loads these columns of the existing "
            "table %r into new columns; the old columns are NULL in the rows "
            "loaded from now on: %s",
            self.stream_name,
            self.target_table,
            describe_renames(renamed),
        )

    def _warn_json_text_keys(self, existing: Mapping[str, str]) -> None:
        """Warn of keys stored as JSON strings before DUCKLKD-123.

        Before DUCKLKD-123, JSON text in a top-level key declared an object
        or array was stored as a JSON string; it now loads as the object or
        array, so a merge no longer matches the rows loaded the old way and
        adds them again. Warned once per run, for a table whose JSON key
        column holds such a string; only those streams' tables are read.
        """
        if self._json_text_rule is None:
            return
        existing_types = {name.lower(): typ for name, typ in existing.items()}
        for key in self._key_properties:
            rule = self._json_text_rule.properties.get(key)
            column = self._column_name_mapping.get(key, key)
            if rule is None or not rule.decodes:
                continue
            if existing_types.get(column.lower(), "").upper() != "JSON":
                continue
            if not self.connector.has_json_text_strings(
                self.target_schema, self.target_table, column, rule.decodes
            ):
                continue
            self.logger.warning(
                "Stream %r: key property %r is declared %s, so JSON text in it "
                "loads as that value, not as a JSON string as before DUCKLKD-123. "
                "Rows already in table %s with such a key stored as a JSON string "
                "no longer match a merge, and are loaded again beside the new "
                "ones. Fully refresh the table, or rewrite those keys.",
                self.stream_name,
                key,
                " or ".join(sorted(rule.decodes)),
                self.target_table,
            )

    def _check_nested_columns(self, existing: Mapping[str, str]) -> None:
        """Refuse a key, a partition or a sort on a STRUCT or LIST column.

        A key must compare as one value, and DuckLake refuses to sort by a
        struct, while an identity partition on one would write a directory per
        distinct value. The table's own type decides for a column it has, the
        stream's for a new one, as in ``_check_partition_types``;
        ``existing`` is the table's columns before this run.

        Raises:
            ValueError: For a key on a nested column.
            LayoutError: For a partition or sort on one.
        """
        types = {c["name"].lower(): c["type"] for c in self.ducklake_schema}
        nested = {name for name, typ in types.items() if is_nested_type(typ)}
        if not nested:
            return
        types.update({name.lower(): typ for name, typ in existing.items()})
        nested = {name for name, typ in types.items() if is_nested_type(typ)}
        for key in self.key_properties or ():
            if key.lower() in nested:
                msg = (
                    f"stream {self.stream_name!r}: key property {key!r} is a STRUCT "
                    "or LIST column, which can't be a key. Key on scalar "
                    "properties, or set nested_types: json for this stream."
                )
                raise ValueError(msg)
        keys = [("partition", k.column) for k in self.layout.partition or ()] + [
            ("sort", k.column) for k in self.layout.sort or ()
        ]
        for kind, column in keys:
            if column.lower() in nested:
                msg = (
                    f"stream {self.stream_name!r}: {kind} on column {column!r}, "
                    "a STRUCT or LIST column. Partition and sort on scalar "
                    "columns, or set nested_types: json for this stream."
                )
                raise LayoutError(msg)

    def _columns_cast_on_insert(
        self, staged_columns: list[dict[str, str]]
    ) -> Mapping[str, InsertCast]:
        """The properties whose columns the table has as another type.

        Maps each such column to the INSERT's cast of it, and logs once
        naming them: a warning for the casts that may fail or change a
        value, saying which no value can load, and an info message for the
        lossless ones. DuckLake changes a column's type in place only to
        widen it (``_safe_widen_target``), so the INSERT casts the staged
        values to the column's type: text such as ``'7'`` loads into a
        BIGINT column (DUCKLKD-137), 1 into a BOOLEAN one (DUCKLKD-142).
        Values the cast can't load failed the INSERT, at the end of the run
        for an overwrite (a number into a DATE column, which DuckDB has no
        cast for: DUCKLKD-145), and values it changes loaded silently (5 as
        true, a date-time's date alone: DUCKLKD-143). ``_check_staged_values``
        checks each batch of these columns before it is loaded or staged.

        ``staged_columns`` are ``ducklake_schema``'s columns at the types
        their values are staged at (``_staged_columns``). Left out, as other
        code handles them: a column whose values staging converts to its type
        (a number into an integer column, say), a BLOB column
        (``_check_blob_columns``), and a STRUCT or LIST one (the connector).
        Run in setup, once the table's types are read.
        """
        casts: dict[str, InsertCast] = {}
        for declared, staged in zip(self.ducklake_schema, staged_columns, strict=True):
            name = declared["name"]
            table_type = self._table_types.get(name.lower())
            if table_type is None or is_nested_type(table_type):
                continue
            staged_type = staging_type(table_type)
            if pa.types.is_binary(staged_type) or (
                staged["type"] == table_type and not pa.types.is_string(staged_type)
            ):
                continue
            if (cast := insert_cast(declared["type"], table_type)) is not None:
                casts[name] = cast
        lossless = {name: cast for name, cast in casts.items() if cast.lossless}
        if lossless:
            self.logger.info(
                "Stream %r declares properties whose columns table %s has as "
                "another type: %s. %s Their values load unchanged as the "
                "column's type.",
                self.stream_name,
                self.target_table,
                _describe_casts(lossless),
                _NO_TYPE_CHANGE,
            )
        if lossy := {name: c for name, c in casts.items() if not c.lossless}:
            never = {name: c for name, c in lossy.items() if c.never_loads}
            self.logger.warning(
                "Stream %r declares properties whose columns table %s has as "
                "another type: %s. %s Their values are cast to the column's type "
                "as they load: a batch with a value the cast can't load fails "
                "before it is loaded, and values the cast changes follow "
                "value_type_checking.%s %s",
                self.stream_name,
                self.target_table,
                _describe_casts(lossy),
                _NO_TYPE_CHANGE,
                f" DuckDB can't cast {_describe_casts(never)} at all, so a batch "
                "with a value for any of them fails."
                if never
                else "",
                _TYPE_CHANGE_FIXES,
            )
        return casts

    @property
    def _checked_casts(self) -> dict[str, InsertCast]:
        """The INSERT casts ``_check_staged_values`` checks the values of.

        A lossless cast has nothing to find, unless a key's values merge.
        """
        keys = {key.lower() for key in self.key_properties}
        return {
            name: cast
            for name, cast in self._cast_on_insert.items()
            if not cast.lossless or name.lower() in keys
        }

    def _check_staged_values(self, file_location: str) -> None:
        """Check a staged batch's values for their columns' casts.

        For the columns of ``_columns_cast_on_insert`` whose cast may fail or
        change a value (and key columns, whose values may cast to one key),
        in one query (``DuckLakeConnector.cast_findings``), before the batch
        is loaded or staged for an overwrite, so an overwrite fails at its
        first such batch and the table keeps its rows.

        - A value the column's cast can't load fails the batch, as does any
          value of a pair DuckDB has no cast for (``InsertCast.never_loads``),
          so a stream sending only NULLs for such a column loads. A key column
          is checked over every row (a merge or a delete casts each key), any
          other only over the rows inserted: with ``delete_marked``, a row
          marked deleted is never inserted, so its other columns may hold
          anything.
        - A value that casts only by losing part of itself (``'1.5'`` into
          BIGINT, 5 into BOOLEAN, a time of day for a DATE), and, for a load
          that matches rows by key, key values that cast to one key (``'7'``
          and ``'7.0'``, loaded as two rows) follow ``value_type_checking``:
          a warning, or a failure under strict. Keys are compared within the
          batch only.

        Raises:
            ValueError: For a value that can't load, or under strict, one
                that loads changed; naming each column, its type and a few
                values.
        """
        casts = self._checked_casts
        if not casts:
            return
        findings = self.connector.cast_findings(
            file_location,
            casts,
            list(self.key_properties),
            live=f'"{DELETED_AT_COLUMN}" IS NULL' if self.delete_marked else None,
            sample=_SAMPLE_VALUES,
            # An append keeps both rows of a key anyway, unless its deletes
            # match rows by key.
            merge_keys=self.applied_load_method != "append" or self.delete_marked,
        )
        where = f"stream {self.stream_name!r}, table {self.target_table}"
        if findings.uncastable:
            refused, declared = [], []
            for column, found in findings.uncastable.items():
                cast = casts[column]
                if cast.never_loads:
                    refused.append(
                        f"column {column!r} is {cast.column}, and the stream "
                        f"declares it {cast.declared}, which DuckDB can't cast to "
                        f"{cast.column}, so no value of it can load: "
                        f"{found.count} value(s) in this batch: "
                        f"{_samples(found.sample)}"
                    )
                else:
                    refused.append(
                        f"column {column!r} is {cast.column}, and {found.count} "
                        f"value(s) aren't: {_samples(found.sample)}"
                    )
                    declared.append(f"{column!r} as {cast.declared}")
            declares = (
                f" The stream declares {', '.join(declared)}." if declared else ""
            )
            msg = (
                f"{where}: {'; '.join(refused)}.{declares} {_NO_TYPE_CHANGE} The "
                f"batch wasn't loaded. {_TYPE_CHANGE_FIXES}"
            )
            raise ValueError(msg)
        problems = []
        for column, found in findings.changed.items():
            cast = casts[column]
            problems.append(
                f"column {column!r} is {cast.column}, and {found.count} value(s) "
                f"{cast.change}: {_samples(found.sample)}"
            )
        if (merged := findings.merged_keys) is not None:
            problems.append(
                f"{merged.count} key value(s) cast to the key of another, so their "
                "records load as separate rows with one key: "
                f"{', '.join(_cut(group) for group in merged.sample)}"
            )
        if not problems:
            return
        if self.config.get("value_type_checking") == STRICT:
            msg = (
                f"{where}: {'; '.join(problems)}. value_type_checking is strict, "
                "so the batch wasn't loaded. Send these values as the column's "
                "type exactly, or set value_type_checking to permissive to load "
                "them as cast."
            )
            raise ValueError(msg)
        self.logger.warning(
            "%s: %s. Loaded as cast; value_type_checking: strict fails the batch "
            "instead.",
            where,
            "; ".join(problems),
        )

    def _check_partition_types(self, existing: Mapping[str, str]) -> None:
        """Refuse an identity partition on a BLOB column.

        DuckLake stores identity partition values as text and fails on bytes
        that aren't UTF-8 ("Invalid unicode (byte sequence mismatch)"), so the
        batch would fail at insert for most binary values. A bucket works.

        The table's own type decides for a column it has (one created as
        VARCHAR keeps its text, whatever the stream now declares), the
        stream's for a new one. Run before ``prepare_table`` applies the
        layout. ``existing`` is the table's columns before this run.
        """
        identity = [k for k in self.layout.partition or () if k.transform == "identity"]
        if not identity:
            return
        types = {c["name"].lower(): c["type"] for c in self.ducklake_schema}
        types.update({name.lower(): typ for name, typ in existing.items()})
        for key in identity:
            column_type = types.get(key.column.lower(), "")
            if pa.types.is_binary(staging_type(column_type)):
                msg = (
                    f"stream {self.stream_name!r}: identity partition on BLOB "
                    f"column {key.column!r}. DuckLake stores identity partition "
                    "values as text and fails on bytes that aren't UTF-8; use "
                    "transform: bucket (with num_buckets) instead."
                )
                raise LayoutError(msg)

    def _check_blob_columns(self) -> None:
        r"""Refuse to load text into a BLOB column without its encoding.

        A table's BLOB column holds bytes; a property that doesn't declare
        ``contentEncoding: base64`` doesn't say how its text stands for them.
        DuckDB's VARCHAR to BLOB cast would store the text's own bytes
        ('hello'), read its backslash escapes ('a\x41' as 'aA'), or fail
        on other text without naming the property.
        """
        for column in self.ducklake_schema:
            name = column["name"]
            table_type = self._table_types.get(name.lower())
            if table_type is None or not pa.types.is_binary(staging_type(table_type)):
                continue
            if declares_base64_binary(self.flatten_schema.get(name, {})):
                continue
            msg = (
                f"Column {name!r} is BLOB, but property {name!r} doesn't declare "
                "contentEncoding: base64, so how its text stands for bytes is "
                "unknown. Declare contentEncoding: base64, as the column was "
                "loaded, or load the text into another column."
            )
            raise ValueError(msg)

    @staticmethod
    def _staged_columns(
        columns: list[dict[str, str]],
        table_types: dict[str, str],
        flattened: dict[str, dict],
    ) -> list[dict[str, str]]:
        """The columns to stage: each at its DDL type, or an existing column's.

        An existing column's own type is used where staging at the stream's
        type would change values before the insert casts them:
        - a number column the table has as DECIMAL, REAL or DOUBLE (staging at
          another scale rounded silently: a DECIMAL(38, 30) column staged at
          the default (38, 9) lost 21 fraction digits, and a DOUBLE column
          staged as a decimal stored 1.5e-12 as 0);
        - a number column the table has as an integer, so a value out of its
          range fails with a clear error and a fraction is rounded with a
          warning, or fails under strict ``value_type_checking``: staged as
          DECIMAL(38, 9), DuckDB's cast rounded 1.5 and 2.4 to 2 silently, and
          a key column ended up with two rows for key 2;
        - a string property the table has as a text column, whose text is then
          kept as sent, whatever its hint (a ``numeric`` hint would otherwise
          store '1.5' as '1.500000000');
        - an ``x-singer.decimal`` string the table has as DECIMAL, such as an
          unsized one in a table created as DECIMAL(18, 3) before it became
          VARCHAR: staged as text, DuckDB's cast rounded it silently, and a
          value too large failed with a bare conversion error;
        - a STRUCT or LIST column the table has with another type: an
          existing JSON column stays JSON, and its values are staged as JSON
          text; an existing STRUCT or LIST column is staged at its own type,
          so every field it has is staged.

        A number column the table has as BOOLEAN is staged as DOUBLE, so the
        batch check sees each value as sent (DuckDB casts any but 0 to true):
        staged as DECIMAL(38, 9), NaN and infinity failed, and 1e-320 and
        0.9999999999 were rounded to 0 and 1 first (DUCKLKD-142).

        ``table_types`` is keyed by lowercased name; ``flattened`` is the
        flattened stream schema the columns were built from.
        """
        staged = []
        for column in columns:
            table_type = table_types.get(column["name"].lower())
            if table_type is None:
                staged.append(column)
                continue
            ours, theirs = staging_type(column["type"]), staging_type(table_type)
            prop = flattened.get(column["name"], {})
            types = prop.get("type") or []
            types = [types] if isinstance(types, str) else types
            use_table_type = (
                is_nested_type(column["type"])
                or is_nested_type(table_type)
                or (_is_fractional(ours) and _is_fractional(theirs))
                or (_is_fractional(ours) and pa.types.is_integer(theirs))
                or (
                    pa.types.is_string(theirs)
                    and [t for t in types if t != "null"] == ["string"]
                )
                or (
                    pa.types.is_decimal(theirs)
                    and prop.get("format") == SINGER_DECIMAL_FORMAT
                )
            )
            if _is_fractional(ours) and pa.types.is_boolean(theirs):
                staged.append({**column, "type": "DOUBLE"})
            else:
                staged.append(
                    {**column, "type": table_type} if use_table_type else column
                )
        return staged

    @property
    def _utc_paths(self) -> frozenset[str]:
        """The lowercased columns and nested leaves whose date-times stage as UTC text.

        The table's TIMESTAMPTZ columns and nested leaves, with either
        ``date_time_type``, so every spelling of an instant (``Z``, another
        offset, or none, which is UTC) stages as one UTC text and the
        in-batch dedup sees one key. So are the columns and leaves of an
        instant into a DATE or TIME column, whose cast needs UTC text
        (``InsertCast.staged_as_utc``).
        """
        return (
            self._utc_leaf_paths()
            | frozenset(
                name.lower()
                for name, cast in self._cast_on_insert.items()
                if cast.staged_as_utc
            )
            | frozenset(
                name
                for name, column_type in self._table_types.items()
                if is_timestamptz(column_type)
            )
            | frozenset(
                path.lower()
                for name, column_type in self._table_types.items()
                for path, leaf_type in nested_leaf_paths(name, column_type)
                if is_timestamptz(leaf_type)
            )
        )

    def _staging_context(self, *, records: bool) -> StagingContext:
        """The staging rules of the stream's columns, for records or BATCH files.

        ``convert_tz_to_utc`` applies to the date-time columns and leaves of
        records and BATCH files alike (DUCKLKD-172); records are written as
        ``record_lines``.
        """
        return StagingContext(
            keys=frozenset(key.lower() for key in self.key_properties),
            utc_paths=self._utc_paths,
            cast_checked=frozenset(name.lower() for name in self._checked_casts),
            convert_tz_paths=(
                frozenset(path.lower() for path in date_time_paths(self.flatten_schema))
                if self.convert_tz_to_utc
                else frozenset()
            ),
            record_lines=records,
        )

    def _utc_leaf_paths(self) -> frozenset[str]:
        """The nested leaves whose cast needs UTC values, by lowercased path.

        A leaf declared a date-time whose STRUCT field the table has as DATE,
        say: as for a top-level column, its value is staged as UTC text, so
        the field gets its UTC date.
        """
        paths = set()
        for column in self.ducklake_schema:
            table_type = self._table_types.get(column["name"].lower())
            if table_type is None:
                continue
            declared = {
                path.lower(): leaf
                for path, leaf in nested_leaf_paths(column["name"], column["type"])
            }
            for path, leaf in nested_leaf_paths(column["name"], table_type):
                declared_leaf = declared.get(path.lower())
                cast = declared_leaf and insert_cast(declared_leaf, leaf)
                if cast and cast.staged_as_utc:
                    paths.add(path.lower())
        return frozenset(paths)

    def _key_column_types(self) -> dict[str, str]:
        """Map each key property to its table column's actual type.

        Merge keys are cast to these types. They come from the table, read in
        setup, because an existing table's types can differ from this stream's
        declared types.
        """
        return {
            key: self._table_types[key.lower()]
            for key in self.key_properties
            if key.lower() in self._table_types
        }

    def start_batch(self, context: dict) -> None:
        """Start the new batch's file, where its records are written as JSON lines."""
        os.makedirs(self.temp_file_dir, exist_ok=True)
        path = os.path.join(
            self.temp_file_dir,
            f"{_path_safe(self.stream_name)}_{context['batch_id']}.jsonl",
        )
        context["records"] = RecordLines(
            path,
            self._value_rules,
            stream=self.stream_name,
            strict=self.config.get("value_type_checking") == STRICT,
            logger=self.logger,
            tombstones=DELETED_AT_COLUMN if self.delete_marked else None,
            keys=self.key_properties,
        )

    def process_record(self, record: dict, context: dict) -> None:
        """Append the record to its batch's file (``record_lines``).

        It has been through the singer-sdk's per-record steps (stream maps,
        ``_sdc_*`` metadata, validation and its date-time parsing, and
        ``type_source``); JSON text its schema says is an object or array is
        decoded here. Flattening, renaming and casting are the staging's, at
        drain (``process_batch``). A record that can't be written fails the
        run, and the batch's file is removed: it holds the source's data.
        """
        # Present when add_record_metadata is on: the record's table version.
        if (version := record.get(VERSION_COLUMN)) is not None:
            self._versions_received.add(version)
        if self._json_text_rule is not None:
            record = cast("dict", decode_json_text(record, self._json_text_rule))
        records: RecordLines = context["records"]
        try:
            records.write(record)
        except Exception:
            records.discard()
            raise

    def process_batch(self, context: dict) -> None:
        """Stage a batch's records in a Parquet file with DuckDB, and load it.

        The batch's file is staged as a BATCH JSONL file is
        (``batch_files.stage_records``): flattened, renamed and cast in SQL,
        each key's last record kept. Values a cast would change are reported
        by ``_report_findings``. The batch's file, and the staged file unless
        an overwrite keeps it, are removed whether or not the batch loads:
        they hold the source's data.
        """
        records: RecordLines = context["records"]
        staged = self._next_temp_file()
        try:
            records.close()
            rows = stage_records(
                records.path,
                self._batch_columns({}, json_text=False),
                staged,
                stream=self.stream_name,
                context=self._staging_context(records=True),
                settings=self._batch_staging_settings(rows=self.current_size),
                on_findings=lambda found: self._report_findings(found, files=False),
                database=self._staging_database,
            )
            self.logger.info(
                "Staged %d record(s) of %s as %d row(s) in %s",
                self.current_size,
                self.stream_name,
                rows,
                staged,
            )
            self._load_staged_file(staged)
        finally:
            records.discard()
            if staged not in {kept.path for kept in self._staged_files}:
                Path(staged).unlink(missing_ok=True)

    def load_batch_files(
        self,
        encoding: BaseBatchFileEncoding,
        files: Sequence[str],
        *,
        version: int | None = None,
        time_extracted: str | None = None,
        storage_params: Mapping[str, Any] | None = None,
    ) -> None:
        """Load a BATCH message's files, read by DuckDB, not as records (DUCKLKD-119).

        DuckDB stages the files' rows in one Parquet file at
        ``staged_columns`` (``batch_files.stage_batch``), which loads as a
        batch of records does (``_load_staged_file``): the cast checks,
        merge, append or overwrite, deletes, provenance and writeCompleted
        alike. The target drains the sink first, so records received before
        the message load before its rows. Values a cast would change are
        reported by ``_report_batch_findings``. What needs each record in
        Python doesn't apply, as in the singer-sdk's own BATCH handling:
        ``validate_records``, and stream map transforms (the target refuses
        a stream that has them); ``type_source`` is refused here.
        A message with an empty manifest loads nothing.

        Args:
            encoding: The message's encoding.
            files: Its manifest.
            version: Its table version, for ``_sdc_table_version``.
            time_extracted: Its ``time_extracted``, for ``_sdc_extracted_at``.
            storage_params: fsspec options for files in object storage.

        Raises:
            LayoutError: If the stream has a ``type_source``.
        """
        if self._coercer is not None:
            msg = (
                f"stream {self.stream_name!r}: type_source converts each record's "
                "values in Python, and BATCH files are loaded by DuckDB without "
                "reading their rows into Python. Send the stream as RECORD "
                "messages (turn the tap's BATCH output off for it), or declare "
                "its types in the tap's SCHEMA."
            )
            raise LayoutError(msg)
        if not files:
            return
        staged = self._next_temp_file()
        staged_rows = stage_batch(
            files,
            encoding,
            self._batch_columns(self._batch_metadata(version, time_extracted)),
            staged,
            stream=self.stream_name,
            context=self._staging_context(records=False),
            storage_params=storage_params,
            settings=self._batch_staging_settings(),
            logger=self.logger,
            on_findings=lambda found: self._report_findings(found, files=True),
        )
        self.logger.info(
            "Staged %d of %d row(s) read from %d BATCH file(s) for %s in %s",
            staged_rows.staged,
            staged_rows.read,
            len(files),
            self.stream_name,
            staged,
        )
        # Rows read, as RECORD messages count the records received.
        self.record_counter_metric.increment(staged_rows.read)
        if not staged_rows.staged:
            Path(staged).unlink(missing_ok=True)
            return
        if self.include_sdc_metadata_properties and version is not None:
            self._versions_received.add(version)
        self._load_staged_file(staged)

    def _batch_staging_settings(self, rows: int | None = None) -> dict[str, str]:
        """The staging connection's settings: the lake connection's limits.

        Its memory limit and threads, so staging uses no more than loading
        does, and this sink's temporary directory, where DuckDB spills what
        the key dedup holds past the limit. For a batch of ``rows`` records,
        no more threads than the row groups it fills: DuckDB works on a row
        group per thread, so a batch of 10,000 records staged on 4 threads
        took the same time as on one, and 60% more CPU.

        Args:
            rows: The records of the batch; None for BATCH files.
        """
        memory_limit, threads = self.connector.execute(
            "SELECT current_setting('memory_limit'), current_setting('threads')"
        ).fetchone()
        if rows is not None:
            threads = max(1, min(int(threads), -(-rows // _ROW_GROUP_SIZE)))
        return {
            "memory_limit": str(memory_limit),
            "threads": str(threads),
            "temp_directory": self.temp_file_dir,
        }

    def _batch_metadata(
        self, version: int | None, time_extracted: str | None
    ) -> dict[str, Any]:
        """The ``_sdc_*`` values of a BATCH message's rows (``add_record_metadata``).

        Those the singer-sdk gives a RECORD message's record, from the
        message, except ``_sdc_deleted_at``, which is each row's own.
        """
        if not self.include_sdc_metadata_properties:
            return {}
        values: dict[str, Any] = {}
        message = {"version": version, "time_extracted": time_extracted}
        self._add_sdc_metadata_to_record(values, message, {})
        values.pop(DELETED_AT_COLUMN, None)
        return values

    def _column_paths(self) -> dict[str, tuple[str, ...]]:
        """Each column, by its final name, mapped to the path of its property.

        A column's property is at its flattened name's path, before conforming
        and truncation: ``("o", "a")`` for ``o__a`` flattened from object
        ``o``. The ``_sdc_*`` metadata columns are properties too.
        """
        paths = flattened_paths(self.schema, max_level=self.flatten_max_level)
        return {
            self._column_name_mapping.get(name, name): path
            for name, path in paths.items()
        }

    def _batch_columns(
        self, metadata: Mapping[str, Any], *, json_text: bool = True
    ) -> list[BatchColumn]:
        """The staged columns, and where a row's value for each comes from.

        A column's value is the property at its path (flattened, then
        conformed or truncated), or one of ``metadata``. With ``json_text``,
        JSON text where an object or array is declared is decoded by the
        staging; a record's was decoded as it was received.
        """
        paths = self._column_paths()
        flattened = {column: name for name, column in self._column_name_mapping.items()}
        rules = self._json_text_rule.properties if self._json_text_rule else {}
        columns = []
        for column in self.staged_columns:
            name = flattened.get(column["name"], column["name"])
            if name in metadata:
                columns.append(
                    BatchColumn(column["name"], column["type"], value=metadata[name])
                )
                continue
            path = paths[column["name"]]
            columns.append(
                BatchColumn(
                    column["name"],
                    column["type"],
                    path=path,
                    flattened=name,
                    json_text=rules.get(path[0]) if json_text else None,
                    table_type=self._table_types.get(column["name"].lower(), ""),
                )
            )
        return columns

    def _report_findings(self, found: list[FoundValues], *, files: bool) -> None:
        """Warn of the values the staging's casts change, or fail under strict.

        A number its column rounds, an object's key a STRUCT doesn't
        declare, or a date-time a DATE or TIME column cuts, loads changed
        with a warning, or fails the batch of records (or the BATCH
        message's files) under strict ``value_type_checking``.

        Args:
            found: The findings, per file.
            files: Whether they are BATCH files', named in the message;
                else they are a batch of records'.

        Raises:
            ValueError: Under strict ``value_type_checking``, naming each
                column and change (and file), and a few values.
        """
        unit, not_loaded = (
            ("files", "files weren't") if files else ("batch", "batch wasn't")
        )
        problems = [
            (f"BATCH file {each.url}: " if files else "")
            + f"column {each.finding.column!r} "
            f"{each.finding.change} ({each.count} value(s)"
            + (
                ", in a key column, so rows whose keys now match are merged"
                if each.finding.key
                else ""
            )
            + f"): {_samples(each.sample)}"
            for each in found
        ]
        if self.config.get("value_type_checking") == STRICT:
            msg = (
                f"stream {self.stream_name!r}: {'; '.join(problems)}. "
                f"value_type_checking is strict, so the {not_loaded} loaded. Send "
                "these values as their columns hold them, or set "
                "value_type_checking to permissive to load them changed."
            )
            raise ValueError(msg)
        self.logger.warning(
            "stream %r: %s. Loaded changed; value_type_checking: strict fails the "
            "%s instead.",
            self.stream_name,
            "; ".join(problems),
            unit,
        )

    def _get_memory_usage_mb(self) -> float:
        """Get current process memory usage in MB."""
        process = psutil.Process()
        return process.memory_info().rss / (1024 * 1024)

    def _next_temp_file(self) -> str:
        """The path of the next batch's staged Parquet file, its directory made."""
        os.makedirs(self.temp_file_dir, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        file_name = (
            f"{_path_safe(self.stream_name)}_{timestamp}_{self.files_saved:05d}.parquet"
        )
        self.files_saved += 1
        return os.path.join(self.temp_file_dir, file_name)

    def _load_staged_file(self, temp_file_path: str) -> None:
        """Load a staged batch, or keep it for an overwrite's replace.

        A batch of records (``process_batch``) and a BATCH message's files
        (``load_batch_files``) are staged alike, at ``staged_columns``.
        """
        self._check_staged_values(temp_file_path)
        # get the columns from the file and the table
        file_columns = [col["name"] for col in self.ducklake_schema]
        table_columns = self._table_columns

        if self._stages_batches:
            # Kept, and loaded with every other batch in one transaction at
            # clean_up, so readers see the old table until the new one is whole.
            self._staged_files.append(
                StagedFile(temp_file_path, tuple(self.key_properties or ()))
            )
            self._add_staged_file_columns(file_columns)
            return

        with self._committing([temp_file_path]) as commit:
            # Without key properties, or with load method append, insert.
            if self.applied_load_method == "append":
                self.connector.insert_into_table(
                    file_location=temp_file_path,
                    target_schema_name=self.target_schema,
                    table_name=self.target_table,
                    file_columns=file_columns,
                    target_table_columns=table_columns,
                    delete_marked_keys=(
                        list(self.key_properties) if self.delete_marked else None
                    ),
                    key_column_types=self._key_column_types(),
                    commit=commit,
                )
            else:
                self.connector.merge_into_table(
                    file_location=temp_file_path,
                    target_schema_name=self.target_schema,
                    table_name=self.target_table,
                    file_columns=file_columns,
                    target_table_columns=table_columns,
                    key_properties=list(self.key_properties),
                    key_column_types=self._key_column_types(),
                    delete_marked=self.delete_marked,
                    commit=commit,
                )

        self._loaded_batches += 1
        # The commit's own count: reading the footer again could fail the run
        # after its rows are committed.
        if self._loaded_rows is not None:
            self._loaded_rows = (
                None if commit.rows is None else self._loaded_rows + commit.rows
            )
        # delete file after insert
        os.remove(temp_file_path)
        self.logger.info(
            f"[Memory] After merging temp file: {self._get_memory_usage_mb():.2f} MB"
        )

    def clean_up(self) -> None:
        """Perform per-stream cleanup.

        For an overwrite, replace the table's rows with every staged batch in
        one transaction first. The SDK cleans up after the final drain and
        before it writes STATE, so STATE follows the commit, and a failed
        replace fails the run with the old rows intact.
        """
        try:
            if self.has_uncommitted_overwrite:
                self._commit_overwrite()
            self._flush_inlined_data_if_due()
            if self._coercer is not None:
                self._coercer.report()
            super().clean_up()
        finally:
            self.remove_temp_files()

    def _add_staged_file_columns(self, columns: list[str]) -> None:
        """Note the columns of a staged batch, in the order first staged."""
        self._staged_file_columns += [
            c for c in columns if c not in self._staged_file_columns
        ]

    def _commit_overwrite(self) -> None:
        """Replace the table's rows with every staged batch, in one transaction."""
        files = self._staged_files
        paths = [staged.path for staged in files]
        with self._committing(paths, operation=FULL_REFRESH) as commit:
            self.connector.replace_table_contents(
                staged_files=files,
                target_schema_name=self.target_schema,
                table_name=self.target_table,
                file_columns=self._staged_file_columns,
                target_table_columns=self._table_columns,
                delete_marked=self.delete_marked,
                commit=commit,
            )
        self._overwrite_pending = False

    def stage_for_overwrite(self) -> None:
        """Stage the records left here for the overwrite replacing this sink.

        Called before this sink's last drain when the sink rebuilt for a new
        SCHEMA overwrites and this one doesn't: an ``overwrite_if_no_pk``
        stream whose new SCHEMA has no key properties (DUCKLKD-124). The
        records it still holds then join the overwrite (``hand_over``), so
        the replace keeps them. Batches it already loaded can't: the replace
        removes them, as every row the table had, which is warned about.
        """
        if self._loaded_batches:
            rows = "?" if self._loaded_rows is None else str(self._loaded_rows)
            self.logger.warning(
                "Stream %r now overwrites its table %s.%s (overwrite_if_no_pk: "
                "its new SCHEMA has no key properties). The %s row(s) in %d "
                "batch(es) it loaded into the table earlier in this run are "
                "replaced too; only the records it still held at the change "
                "are kept.",
                self.stream_name,
                self.target_schema,
                self.target_table,
                rows,
                self._loaded_batches,
            )
        self._stages_batches = True

    def hand_over(self, successor: ducklakeSink) -> None:
        """Pass the stream on to the sink rebuilt for its new SCHEMA (DUCKLKD-124).

        This sink was drained as the successor was set up, so no record is
        left here; what carries over is the stream's state:

        - the table versions received and announced, so an ACTIVATE_VERSION
          after the change still retires the rows of other versions;
        - for an overwrite successor, the batches staged here (this sink's
          own as an overwrite, or its last ones: ``stage_for_overwrite``),
          which the successor's replace loads with its own, so the table is
          replaced once. The successor stages into this sink's directory
          from here on (continuing its file numbering), and this sink, which
          stages nothing more, takes the successor's unused one, so cleaning
          it up leaves the batches alone.

        If this sink overwrites and the successor doesn't (an
        ``overwrite_if_no_pk`` stream that now has key properties), this
        sink's replace is committed now, and the successor merges into the
        rows it loaded.
        """
        successor._versions_received |= self._versions_received
        successor._versions_announced |= self._versions_announced
        if not successor.should_overwrite_table:
            if self.has_uncommitted_overwrite:
                self._commit_overwrite()
            return
        successor._staged_files[:0] = self._staged_files
        self._staged_files = []
        successor._staged_file_columns = self._staged_file_columns
        self._staged_file_columns = []
        successor.files_saved = self.files_saved
        self.temp_file_dir, successor.temp_file_dir = (
            successor.temp_file_dir,
            self.temp_file_dir,
        )
        self._overwrite_pending = False

    @property
    def applied_load_method(self) -> str:
        """How the sink loads: overwrite, append, or merge.

        Overwrite when the table is replaced (``should_overwrite_table``);
        append without key properties, as a merge needs them; else
        ``load_method``.
        """
        if self.should_overwrite_table:
            return "overwrite"
        if not self.key_properties or self.load_method == "append":
            return "append"
        return "merge"

    @contextlib.contextmanager
    def _committing(
        self, staged_files: list[str] | None, operation: str | None = None
    ) -> Iterator[CommitProvenance]:
        """The provenance of the commit made in the block (DUCKLKD-90).

        The block passes it to the connector, which records it on the
        commit's snapshot. If the block succeeds, the commit is reported to
        the run's ledger, when writeCompleted events are on. Counting rows
        never fails the run: rows that can't be counted are left out, with a
        warning, and the commit still goes ahead.

        Args:
            staged_files: The parquet files the commit loads, whose rows are
                the commit's rows (none for an empty overwrite: 0 rows); None
                for a commit that loads no rows of its own, a delete.
            operation: The commit's operation (``provenance``), when it isn't
                a plain append or merge.
        """
        rows: int | None = None
        if staged_files is not None:
            try:
                rows = sum(pq.read_metadata(path).num_rows for path in staged_files)
            except Exception as error:  # noqa: BLE001 (advisory: never fails the run)
                self.logger.warning(
                    "Couldn't count the rows of a batch of %s, which leaves them "
                    "out of its snapshot's commit info and writeCompleted "
                    "event: %s",
                    self.target_table,
                    error,
                )
        commit = CommitProvenance(
            stream=self.stream_name,
            load_method=self.applied_load_method,
            rows=rows,
            operation=operation,
        )
        ledger = self._write_ledger
        started_at = datetime.now(timezone.utc)
        yield commit
        if ledger is None:
            return
        ledger.record(
            self.target_schema,
            self.target_table,
            self.stream_name,
            # A delete loads no rows; a batch that couldn't be counted is unknown.
            rows=0 if staged_files is None else rows,
            load_method=self.applied_load_method,
            started_at=started_at,
            completed_at=datetime.now(timezone.utc),
        )

    def _flush_inlined_data(self) -> None:
        """Flush the table's inlined rows to Parquet, as this stream's commit."""
        commit = CommitProvenance(
            stream=self.stream_name,
            load_method=self.applied_load_method,
            operation=FLUSH_INLINED_DATA,
        )
        self.connector.flush_inlined_data(
            self.target_schema, self.target_table, commit=commit
        )

    @property
    def has_uncommitted_overwrite(self) -> bool:
        """Whether this is an overwrite whose replace hasn't been committed yet.

        Until it is, STATE must not be emitted (see
        ``Targetducklake._write_state_message``). One handed over to the
        sink rebuilt for a new SCHEMA is that sink's (``hand_over``).
        """
        return self._overwrite_pending

    def remove_temp_files(self) -> None:
        """Remove this stream's dedicated temp directory."""
        if hasattr(self, "temp_file_dir"):
            self.logger.info(
                f"Cleaning up temp directory for stream {self.stream_name}: {self.temp_file_dir}"
            )
            try:
                if os.path.exists(self.temp_file_dir):
                    shutil.rmtree(self.temp_file_dir)
            except Exception as e:
                self.logger.warning(
                    f"Non-fatal error during temp directory cleanup for {self.stream_name}: {e}"
                )

    def activate_version(self, new_version: int) -> None:
        """Handle ACTIVATE_VERSION: retire rows that are not in the activated version.

        A full-table tap sends its records with a table version, then
        ACTIVATE_VERSION for it; rows of any other version (or none) are gone
        at the source. As in the SDK, they are marked deleted
        (``_sdc_deleted_at`` set) by default, and removed with ``hard_delete``. The target drains this sink first (see
        ``Targetducklake._process_activate_version_message``), so no record
        of the version is still buffered.

        Nothing is deleted when:
        - records carry no version (``add_record_metadata`` is off);
        - no record of this version has been received and the version
          wasn't announced before, as when a tap announces the version
          before sending its records, which would otherwise empty the table
          for the whole sync (a second ACTIVATE_VERSION with no records
          between means the source is empty, and every other row goes);
        - the stream is an overwrite, which replaces the whole table at
          clean_up anyway, and must not empty it early.
        """
        if not self.include_sdc_metadata_properties:
            self.logger.warning(
                f"Ignoring ACTIVATE_VERSION {new_version} for {self.stream_name}: "
                "records carry their table version only with add_record_metadata, "
                "so rows of older versions can't be told apart."
            )
            return
        if self.should_overwrite_table:
            self.logger.info(
                f"ACTIVATE_VERSION {new_version} for {self.stream_name}: the "
                "overwrite replaces the whole table at the end of the stream."
            )
            return
        if (
            new_version not in self._versions_received
            and new_version not in self._versions_announced
        ):
            # A second ACTIVATE_VERSION for the version, even with no records
            # between, ends its sync: the source is then empty.
            self._versions_announced.add(new_version)
            self.logger.info(
                f"ACTIVATE_VERSION {new_version} for {self.stream_name} arrived "
                "before any of its records; nothing to remove yet."
            )
            return
        with self._committing(None, operation=ACTIVATE_VERSION) as commit:
            if self.config.get("hard_delete", False):
                self.connector.delete_other_versions(
                    self.target_schema, self.target_table, new_version, commit=commit
                )
                return
            # As the SDK does by default: mark them deleted, at the current
            # UTC time, and keep them. A row the source sends again is revived
            # when it is next loaded (its own _sdc_deleted_at is empty).
            self.connector.mark_other_versions_deleted(
                self.target_schema, self.target_table, new_version, commit=commit
            )


def _path_safe(stream_name: str) -> str:
    """The stream name as one staging file or directory name.

    A path separator in a stream name would make the staging path name a
    directory that doesn't exist; the table keeps the name as it is.
    """
    for separator in ("/", os.sep, os.altsep):
        if separator:
            stream_name = stream_name.replace(separator, "_")
    return stream_name


def stream_name_to_dict(stream_name, separator="-"):
    catalog_name = None
    schema_name = None
    table_name = stream_name

    # Schema and table name can be derived from stream if it's in <schema_nama>-<table_name> format
    s = stream_name.split(separator)
    if len(s) == 2:
        schema_name = s[0]
        table_name = s[1]
    if len(s) > 2:
        catalog_name = s[0]
        schema_name = s[1]
        table_name = "_".join(s[2:])

    return {
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "table_name": table_name,
    }
