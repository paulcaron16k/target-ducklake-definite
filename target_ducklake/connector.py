"""DuckLake connector for managing database connections."""

from __future__ import annotations

import json
import logging
import math
import time
import uuid
import warnings
from dataclasses import replace
from typing import TYPE_CHECKING, Any, NamedTuple, TypeGuard

import duckdb
from singer_sdk.connectors import SQLConnector
from singer_sdk.connectors.sql import JSONSchemaToSQL
from sqlalchemy.types import (
    BIGINT,
    DECIMAL,
    INTEGER,
    JSON,
    VARCHAR,
    TypeEngine,
    UserDefinedType,
)

from target_ducklake.conform import fold_case, fold_case_sql
from target_ducklake.duckdb_types import quote_identifier, quote_literal
from target_ducklake.insert_casts import (
    CastFindings,
    Found,
    findings_query,
    merged_keys_query,
    read_findings,
)
from target_ducklake.layout import PartitionKey, SortKey, TableLayout, same_keys
from target_ducklake.parquet_utils import (
    NestedFieldAddition,
    is_nested_type,
    nested_schema_changes,
    number_precision_and_scale,
)
from target_ducklake.type_hints import (
    decimal_hint,
    declares_base64_binary,
    hint_fits_json_type,
    hinted_type,
    is_binary_hint,
    is_decimal_hint,
    is_default_type_hint,
)
from target_ducklake.write_completed import PRODUCER as COMMIT_AUTHOR
from target_ducklake.write_completed import TableSnapshots

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from target_ducklake.insert_casts import InsertCast
    from target_ducklake.provenance import CommitProvenance

logger = logging.getLogger(__name__)


# The SDK's record metadata columns: the record's table version, and the time
# a row was deleted at the source. Short enough never to be truncated.
VERSION_COLUMN = "_sdc_table_version"
DELETED_AT_COLUMN = "_sdc_deleted_at"

# The DuckDB session's time zone (DUCKLKD-148). DuckDB reads a date-time
# without an offset in it wherever a TIMESTAMPTZ takes one (an INSERT, a
# merge's key match, a date cast to TIMESTAMPTZ), and a TIMESTAMPTZ as a
# TIMESTAMP, DATE or TIME in it. Its default is the machine's local zone, so
# the session is set to UTC: such a date-time is a UTC one wherever the target
# runs. SET GLOBAL, since every query runs on a cursor, a connection of its
# own that a plain (session) SET doesn't reach.
SESSION_TIME_ZONE = "UTC"

# Integer type widths for deciding safe in-place widening (e.g. INTEGER -> BIGINT).
_INT_TYPE_RANK = {
    "TINYINT": 1,
    "SMALLINT": 2,
    "INT": 3,
    "INTEGER": 3,
    "BIGINT": 4,
    "HUGEINT": 5,
}

# Postgres error messages that indicate transient connectivity issues.
# These surface as plain duckdb.Error (not IOException) when DuckLake's
# internal snapshot query hits a dropped Postgres connection.
_TRANSIENT_ERROR_PATTERNS = (
    "SSL connection has been closed unexpectedly",
    "Failed to get data file list from DuckLake"
)


# The message of SQLite's SQLITE_BUSY, which DuckDB passes on.
_SQLITE_LOCKED = "database is locked"
# execute()'s retry reason for it, on a SQLite catalog (DUCKLKD-82).
_LOCKED_SQLITE_CATALOG = "SQLite catalog locked"


def is_transient_error(error: duckdb.Error) -> bool:
    """Check if a duckdb.Error is a transient connection issue worth retrying."""
    msg = str(error)
    return any(pattern in msg for pattern in _TRANSIENT_ERROR_PATTERNS)


def _by_lower_name(column_types: dict[str, str]) -> dict[str, tuple[str, str]]:
    """Map each lowercased column name to the column's (name, type)."""
    return {name.lower(): (name, typ) for name, typ in column_types.items()}


# The staged rows to insert when rows marked deleted are deleted
# (delete_rows_with_deleted_at, DUCKLKD-23): only those not marked.
_NOT_MARKED_DELETED = f' WHERE "{DELETED_AT_COLUMN}" IS NULL'


def _not_marked(delete_marked: bool) -> str:  # noqa: FBT001
    """The filter keeping unmarked staged rows, or nothing."""
    return _NOT_MARKED_DELETED if delete_marked else ""


def _changes_table(changes: dict[str, list[str]], table_id: int) -> bool:
    """Whether a snapshot's ``changes`` name the table by its id.

    DuckLake lists created schemas, tables and views by name (the keys
    ending ``_created``), and every other change by id.
    """
    return any(
        str(table_id) in ids
        for kind, ids in changes.items()
        if not kind.endswith("_created")
    )


def _unquoted(identifier: str) -> str:
    """An identifier as DuckLake stores it in a sort expression, without quotes.

    A name that needs quoting (``"Foo Bar"``) is stored quoted; a plain one
    (``Tenant``) isn't. Comparing the unquoted name keeps an unchanged sort
    order from being re-applied every run.
    """
    if len(identifier) > 1 and identifier[0] == identifier[-1] == '"':
        return identifier[1:-1].replace('""', '"')
    return identifier


class StagedFile(NamedTuple):
    """A batch an overwrite staged: its parquet file, and the keys it is unique by.

    The in-batch dedup leaves one row per key in the file. Without keys
    (``overwrite_if_no_pk``), ``keys`` is empty and every row is a row.
    """

    path: str
    keys: tuple[str, ...]


class DuckLakeConnectorError(Exception):
    """Custom exception for DuckLake connector errors."""


class DuckDBType(UserDefinedType):
    """A column type rendered exactly as its DuckDB name, e.g. ``TIMESTAMPTZ``.

    SQLAlchemy's generic types lose detail when rendered: ``TIMESTAMP(timezone=True)``
    renders as plain ``TIMESTAMP``.
    """

    cache_ok = True

    def __init__(self, name: str) -> None:
        """Store the DuckDB type name."""
        self.name = name

    def get_col_spec(self, **_kw: Any) -> str:
        """Return the DuckDB type name."""
        return self.name


SINGER_DECIMAL_FORMAT = "x-singer.decimal"


def _is_count(value: object) -> TypeGuard[int]:
    """Whether a declared precision or scale is a plain integer (``True`` isn't)."""
    return isinstance(value, int) and not isinstance(value, bool)


def singer_decimal_size(schema: dict) -> tuple[int, int] | None:
    """The (precision, scale) of an ``x-singer.decimal`` string, if both are usable.

    Both must be integers, precision at least 1 and scale from 0 to precision,
    as target-iceberg requires both: a source that declares a precision but no
    scale is declaring an arbitrary scale (``scale: 0`` is a real scale).
    """
    precision, scale = schema.get("precision"), schema.get("scale")
    if (
        schema.get("format") == SINGER_DECIMAL_FORMAT
        and _is_count(precision)
        and _is_count(scale)
        and 0 <= scale <= precision
        and precision >= 1
    ):
        return precision, scale
    return None


def is_unsized_singer_decimal(schema: dict) -> bool:
    """Whether a property is an ``x-singer.decimal`` string loaded as VARCHAR.

    It is, without a usable precision and scale (``singer_decimal_size``),
    unless an ``x-sql-datatype`` decides the column: a sized ``decimal(p,s)``
    hint, or a supported non-decimal one such as ``double``. A bare
    ``decimal`` or ``numeric`` hint doesn't size it, so it doesn't decide.
    """
    if schema.get("format") != SINGER_DECIMAL_FORMAT or singer_decimal_size(schema):
        return False
    if decimal_hint(schema) is not None:
        return False
    return (
        is_decimal_hint(schema)
        or is_default_type_hint(schema)
        or hinted_type(schema) is None
    )


def _schema_leaves(path: str, schema: dict, *, nested: bool) -> list[tuple[str, dict]]:
    """A column's schema, or with ``nested``, each leaf of its shape, by path.

    Struct fields after a dot, list elements as ``[]``: ``o.items[].price``.
    """
    if not nested or not isinstance(schema, dict):
        return [(path, schema)]
    properties = schema.get("properties")
    if isinstance(properties, dict) and properties:
        return [
            leaf
            for name, child in properties.items()
            for leaf in _schema_leaves(f"{path}.{name}", child, nested=True)
        ]
    items = schema.get("items")
    if isinstance(items, dict) and items:
        return _schema_leaves(f"{path}[]", items, nested=True)
    return [(path, schema)]


class JSONSchemaToDuckLake(JSONSchemaToSQL):
    """Convert JSON Schema types to DuckLake compatible types.

    ``date_time_type`` is the column type of a ``date-time`` property without
    an ``x-sql-datatype`` hint: ``timestamptz`` (TIMESTAMPTZ, the default) or
    ``timestamp`` (TIMESTAMP, wall-clock time).

    ``nested_types`` is ``native`` (the default) or ``json``. With ``native``,
    an object with ``properties`` is a STRUCT and an array with ``items`` is
    a list (``T[]``), each field and element typed as a property would be;
    ``flatten_schema`` keeps those keywords only where the shape is declared
    (see ``flatten._native_shape``). Otherwise objects and arrays are JSON.
    """

    def to_sql_type(self, schema: dict) -> TypeEngine:
        """Convert a property schema, honouring its ``x-sql-datatype`` hint first.

        A supported hint (see ``type_hints``) gives the source column's own type;
        an unsupported one falls back to the JSON Schema type and format, with
        the SDK's warning. A supported hint that the property's JSON type can't
        be loaded into (``uuid`` on an integer, see ``hint_fits_json_type``) is
        ignored with a warning, and the JSON type decides the column.

        A string sent as base64 (``contentEncoding: base64``) is BLOB, with or
        without a binary hint; a binary hint without that encoding is ignored
        (``json_to_ducklake_schema`` warns, naming the property).
        """
        unhinted = {k: v for k, v in schema.items() if k != "x-sql-datatype"}
        if (declared := self._declared_text_type(schema)) is not None:
            return declared
        if is_default_type_hint(schema) or is_binary_hint(schema):
            return super().to_sql_type(unhinted)
        hinted = "DECIMAL" if is_decimal_hint(schema) else hinted_type(schema)
        if hinted is None:
            return super().to_sql_type(schema)
        if hint_fits_json_type(schema, hinted):
            if hinted == "DECIMAL":
                return DECIMAL(*number_precision_and_scale(schema))
            return DuckDBType(hinted)
        warnings.warn(
            f"Ignoring x-sql-datatype '{schema['x-sql-datatype']}': values of "
            f"JSON type {schema.get('type')} can't be loaded into {hinted}.",
            UserWarning,
            stacklevel=2,
        )
        return super().to_sql_type(unhinted)

    @staticmethod
    def _declared_text_type(schema: dict) -> TypeEngine | None:
        """The column of a string whose text the schema says how to read, if any.

        An unsized ``x-singer.decimal`` is VARCHAR, keeping every digit; a
        string sent as base64 is BLOB.
        """
        if is_unsized_singer_decimal(schema):
            return VARCHAR()
        if declares_base64_binary(schema):
            return DuckDBType("BLOB")
        return None

    def __init__(
        self,
        *args,
        date_time_type: str = "timestamptz",
        nested_types: str = "native",
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        if date_time_type == "timestamptz":
            self.register_format_handler(
                "date-time", lambda _: DuckDBType("TIMESTAMPTZ")
            )
        # Objects and arrays: STRUCT and LIST where the shape is declared,
        # otherwise JSON.
        if nested_types == "native":
            self.register_type_handler("object", self._handle_object_type)
            self.register_type_handler("array", self._handle_array_type)
        else:
            self.register_type_handler("object", JSON)
            self.register_type_handler("array", JSON)
        # Override the default type handler for integer type
        self.register_type_handler("integer", self._handle_integer_type)
        # Override number handling to use high-precision decimals by default
        self.register_type_handler("number", self._handle_number_type)
        self.register_format_handler(
            SINGER_DECIMAL_FORMAT, self._handle_singer_decimal_format
        )

    def _handle_object_type(self, jsonschema: dict) -> TypeEngine:
        """A STRUCT of the object's properties, each name quoted; JSON without any."""
        properties = jsonschema.get("properties")
        if not isinstance(properties, dict) or not properties:
            return JSON()
        fields = ", ".join(
            f"{quote_identifier(name)} {self.to_sql_type(child)}"
            for name, child in properties.items()
        )
        return DuckDBType(f"STRUCT({fields})")

    def _handle_array_type(self, jsonschema: dict) -> TypeEngine:
        """A list of the items' type (``T[]``); JSON without items."""
        items = jsonschema.get("items")
        if not isinstance(items, dict) or not items:
            return JSON()
        return DuckDBType(f"{self.to_sql_type(items)}[]")

    def _handle_singer_decimal_format(self, jsonschema: dict) -> TypeEngine:
        """Handle a string with format ``x-singer.decimal``.

        With a usable precision and scale, ``DECIMAL(precision, scale)``, spelt
        out so the values are staged at that type and any rounding is reported;
        a precision above 38 is capped, as for a JSON number. Otherwise the
        decimal is unsized, which no DuckDB DECIMAL holds: the SDK's bare
        ``DECIMAL`` is DECIMAL(18, 3) in DuckDB, which rounds to 3 places and
        fails on more than 15 integer digits, and its ``DECIMAL(precision)`` is
        scale 0, rounding every fraction. So the column is VARCHAR, keeping the
        text digit for digit, as target-iceberg keeps it as a string.
        """
        size = singer_decimal_size(jsonschema)
        if size is None:
            return VARCHAR()
        precision, scale = size
        return DECIMAL(
            *number_precision_and_scale({"precision": precision, "scale": scale})
        )

    def _handle_integer_type(self, jsonschema: dict) -> INTEGER | BIGINT:
        """Handle integer type."""
        minimum = jsonschema.get("minimum", -math.inf)
        maximum = jsonschema.get("maximum", math.inf)
        if minimum >= -(2**31) and maximum < 2**31:
            return INTEGER()
        return BIGINT()

    def _handle_number_type(self, jsonschema: dict) -> DECIMAL:
        """Handle number type with safe default precision.

        Uses the same (precision, scale) as the parquet staging schema, so the
        staged decimal values fit the column exactly. DuckDB supports precision
        up to 38.
        """
        return DECIMAL(*number_precision_and_scale(jsonschema))


class DuckLakeConnector(SQLConnector):
    """Handles DuckLake database connections and setup."""

    def __init__(self, config: dict[str, Any]) -> None:
        """Initialize the DuckLake connector with configuration.

        Args:
            config: Configuration dictionary containing connection parameters

        Raises:
            DuckLakeConnectorError: If required configuration is missing
        """
        super().__init__(config=config)
        self._validate_config()

        # Both required: _validate_config raised without them.
        self.catalog_url: str = config["catalog_url"]
        self.data_path: str = config["data_path"]
        self.catalog_type = config.get("catalog_type", "postgres")
        self.storage_type = config.get("storage_type")
        self.public_key = config.get("public_key")
        self.secret_key = config.get("secret_key")
        self.region = config.get("region")

        self._connection: duckdb.DuckDBPyConnection | None = None
        # Set when execute() detached a locked SQLite catalog (DUCKLKD-82);
        # the next query attaches it again first.
        self._catalog_detached = False
        self.catalog_name = "ducklake_catalog"
        # Set by tag_commits: the run whose data commits are tagged.
        self.run_id: str | None = None
        self.meta_schema = config.get("meta_schema")

    def _validate_config(self) -> None:
        """Validate required configuration parameters."""
        required_params = ["catalog_url", "data_path"]
        missing_params = [
            param for param in required_params if not self.config.get(param)
        ]

        if missing_params:
            raise DuckLakeConnectorError(
                f"Missing required configuration parameters: {', '.join(missing_params)}"
            )

        # Validate cloud storage configuration
        storage_type = self.config.get("storage_type")
        if storage_type in ["GCS", "S3"]:
            has_public_key = bool(self.config.get("public_key"))
            has_secret_key = bool(self.config.get("secret_key"))

            if has_public_key != has_secret_key:
                # One is set but not the other
                missing_key = "secret_key" if has_public_key else "public_key"
                raise DuckLakeConnectorError(
                    f"Storage type is {storage_type} and {('public_key' if has_public_key else 'secret_key')} "
                    f"is provided, but {missing_key} is missing. Both must be provided together."
                )

            if not has_public_key and not has_secret_key:
                logger.info(
                    f"Storage type is {storage_type} but no authentication credentials provided. "
                    f"This will work for public storage or if using instance/environment credentials "
                    f"(e.g., IAM roles, service accounts)."
                )

            # For S3 with explicit credentials, region is required
            if (
                storage_type == "S3"
                and has_public_key
                and not self.config.get("region")
            ):
                raise DuckLakeConnectorError(
                    "Storage type is S3 with explicit credentials, but region is missing. "
                    "Region is required for S3 authentication."
                )

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Get or create the DuckDB connection."""
        if self._connection is None:
            self._connection = self._create_connection()
            logger.info("DuckDB and DuckLake catalog connection created.")
        return self._connection

    def _create_connection(self) -> duckdb.DuckDBPyConnection:
        """Create and configure a new DuckDB connection."""
        try:
            logger.info("Creating DuckDB connection")
            conn = duckdb.connect(database=":memory:")

            # Execute startup script to configure DuckLake
            startup_script = self._build_startup_script()
            conn.execute(startup_script)

            return conn
        except Exception as e:
            raise DuckLakeConnectorError(
                f"Failed to create DuckDB connection: {e}"
            ) from e

    def _build_attach_statement(self) -> str:
        """Build the ATTACH statement for the DuckLake catalog."""
        if self.catalog_type == "duckdb":
            logger.info(
                f"Detected DuckDB catalog type: {self.catalog_type}. Local DuckDB catalog will be used."
            )
            # Inlining off, as for the other catalogs; tables opt in with
            # data_inlining_row_limit (DUCKLKD-39).
            return (
                "ATTACH 'ducklake:metadata.ducklake' AS "
                f"{self.catalog_name} (DATA_INLINING_ROW_LIMIT 0);"
            )

        attach_params = {
            "DATA_PATH": quote_literal(self.data_path),
            "DATA_INLINING_ROW_LIMIT": 0,
        }
        if self.meta_schema:
            attach_params["META_SCHEMA"] = quote_literal(self.meta_schema)

        params_str = ", ".join(
            f"{key} {value}" for key, value in attach_params.items()
        )
        location = quote_literal(f"ducklake:{self.catalog_type}:{self.catalog_url}")
        return f"ATTACH {location} AS {self.catalog_name} ({params_str});"

    def _build_startup_script(self) -> str:
        """Build the DuckDB startup script with extensions and attachments."""
        script_parts = [
            "INSTALL ducklake;",
            "INSTALL postgres;",
            "LOAD postgres;",
            "SET ducklake_max_retry_count=100;",
            f"SET GLOBAL TimeZone = '{SESSION_TIME_ZONE}';",
            # SET GLOBAL is required on duckdb-postgres < f81dd35 (2026-04-20):
            # before that fix, pg_pool_* options register with default (SESSION)
            # scope, so plain SET only writes to the user's session — DuckLake's
            # internal child Connection that runs the postgres ATTACH won't see
            # them and the pool is built with defaults (no reaper, max=10).
            "SET GLOBAL pg_pool_max_connections=64;",
            "SET GLOBAL pg_pool_idle_timeout_millis=60000;",
            "SET GLOBAL pg_pool_enable_reaper_thread=true;",
            "SET GLOBAL pg_pool_enable_thread_local_cache=false;",
        ]

        script_parts.append(self._build_attach_statement())

        # Add secrets for cloud storage if configured
        if self.public_key and self.secret_key:
            if self.storage_type == "GCS":
                script_parts.append(
                    f"CREATE SECRET ("
                    f"TYPE gcs, "
                    f"KEY_ID {quote_literal(self.public_key)}, "
                    f"SECRET {quote_literal(self.secret_key)}"
                    ");"
                )
            elif self.storage_type == "S3":
                # For S3, region is required when using explicit credentials
                secret_parts = [
                    f"TYPE s3, KEY_ID {quote_literal(self.public_key)}",
                    f"SECRET {quote_literal(self.secret_key)}",
                    # Always included: the config requires a region for S3.
                    f"REGION {quote_literal(str(self.region))}",
                ]

                script_parts.append("CREATE SECRET (" + ", ".join(secret_parts) + ");")
        elif self.storage_type in ["GCS", "S3"]:
            # Log info when cloud storage is configured but no auth is provided
            logger.info(
                f"Storage type is {self.storage_type} but no authentication credentials provided. "
                f"Will attempt to access storage without explicit authentication. "
                f"This will only work for public buckets or if using instance/environment credentials."
            )

        return "\n".join(script_parts)

    def execute(
        self,
        query: str,
        parameters: Any = None,
        max_retries: int = 3,
        *,
        commit_id: str | None = None,
    ) -> Any:
        """Execute a query on the DuckDB connection with retry on transient errors.

        Retries, with exponential backoff, on ``duckdb.IOException`` (catalog
        connectivity, S3/GCS errors), on a ``duckdb.Error`` that names a
        dropped connection (``is_transient_error``), and on a SQLite catalog
        that another process holds locked (``_locks_sqlite_catalog``). A
        locked SQLite catalog is detached at once and attached again before
        the next attempt (DUCKLKD-82). All other exceptions are raised
        immediately.

        A data commit's script (``_commit``) passes its ``commit_id``: after
        a failed attempt, the next one first looks for a snapshot with it,
        and returns None without running the script again when the commit
        landed (DUCKLKD-171).

        Args:
            query: SQL query to execute
            parameters: Optional parameters for the query
            max_retries: Maximum number of attempts (default 3)
            commit_id: The data commit's id, when the query is one

        Returns:
            Query result; None for a data commit found already applied

        Raises:
            DuckLakeConnectorError: If query execution fails after all retries
        """
        for attempt in range(1, max_retries + 1):
            # What failed, for the error: the query, or the re-ATTACH before it.
            step = f"Query {query}"
            try:
                if self._catalog_detached:
                    step = (
                        f"Re-attaching the SQLite catalog {self.catalog_url} "
                        f"before query {query}"
                    )
                    self._attach_catalog()
                    step = f"Query {query}"
                if commit_id is not None and attempt > 1:
                    step = f"Looking for commit {commit_id} before query {query}"
                    if self._committed(commit_id):
                        logger.warning(
                            "Commit %s landed before the error; not applying it again",
                            commit_id,
                        )
                        return None
                    step = f"Query {query}"
                logger.debug(f"Executing query: {query}")
                return self._execute_once(query, parameters)
            except duckdb.Error as e:
                reason = self._retry_reason(e)
                if reason is None:
                    msg = f"{step} failed with error: {e}"
                    raise DuckLakeConnectorError(msg) from e
                locked = reason == _LOCKED_SQLITE_CATALOG
                if locked:
                    self._detach_catalog(e)
                sleep_time = 2**attempt
                # Logged on the last attempt too, as it always was.
                logger.warning(
                    f"{reason} executing query (attempt {attempt}/{max_retries}): {e}. "
                    f"Retrying in {sleep_time}s..."
                )
                if attempt == max_retries:
                    held = (
                        f" (the SQLite catalog {self.catalog_url} was locked by "
                        "another process at every attempt)"
                        if locked
                        else ""
                    )
                    msg = (
                        f"{step} failed after {max_retries} attempts "
                        f"with error: {e}{held}"
                    )
                    raise DuckLakeConnectorError(msg) from e
                time.sleep(sleep_time)
            except Exception as e:
                msg = f"{step} failed with error: {e}"
                raise DuckLakeConnectorError(msg) from e
        return None  # unreachable: last attempt either returns or raises

    def _retry_reason(self, error: duckdb.Error) -> str | None:
        """Why ``error`` is worth retrying, for the log; None when it isn't."""
        if self._locks_sqlite_catalog(error):
            return _LOCKED_SQLITE_CATALOG
        if isinstance(error, duckdb.IOException):
            return "Transient IO error"
        if is_transient_error(error):
            return "Transient connection error"
        return None

    def _locks_sqlite_catalog(self, error: duckdb.Error) -> bool:
        """Whether ``error`` is a SQLite catalog's ``database is locked``.

        SQLite allows one writer, and gives up waiting for a lock after
        DuckDB's busy timeout (5 s). When the failed statement is the COMMIT
        of the catalog's transaction, SQLite leaves that transaction open,
        and DuckDB's sqlite extension keeps its connection without rolling
        it back: the attachment then holds the catalog's write lock, and
        every later statement fails with ``database is locked`` too, however
        long it waits. Only detaching the catalog closes that connection
        (DUCKLKD-82). Other catalog types never wedge this way.
        """
        return self.catalog_type == "sqlite" and _SQLITE_LOCKED in str(error)

    def _execute_once(
        self, query: str, parameters: object
    ) -> duckdb.DuckDBPyConnection:
        """Run the query on a new cursor.

        A cursor whose query fails is closed, which ends its failed
        transaction, so the catalog can be detached.
        """
        cursor = self.connection.cursor()
        try:
            return cursor.execute(query, parameters)
        except duckdb.Error:
            cursor.close()
            raise

    def _attach_catalog(self) -> None:
        """Attach the catalog that ``_detach_catalog`` detached."""
        self._run_statement(self._build_attach_statement())
        self._catalog_detached = False
        logger.info("Attached the SQLite catalog %s again", self.catalog_url)

    def _detach_catalog(self, locked: duckdb.Error) -> None:
        """Detach the catalog after ``database is locked``; the next query attaches it.

        Detaching closes the attachment's SQLite connections, so SQLite rolls
        back the transaction a busy COMMIT left open, releasing the lock it
        holds: no other process can read or write the catalog until then.
        The rollback undoes the whole failed transaction, and DuckLake has
        already deleted the data files it wrote, so a retry applies the
        query once.

        Args:
            locked: The ``database is locked`` error, for the error raised
                when the catalog can't be detached.

        Raises:
            DuckLakeConnectorError: If the catalog can't be detached; it stays
                attached, and still locked.
        """
        logger.warning(
            "The SQLite catalog %s is locked; detaching it to release the "
            "lock its attachment may hold",
            self.catalog_url,
        )
        try:
            self._run_statement(f"DETACH DATABASE IF EXISTS {self.catalog_name}")
        except duckdb.Error as error:
            msg = (
                f"The SQLite catalog {self.catalog_url} is locked ({locked}), "
                f"and detaching it to release the lock failed: {error}"
            )
            raise DuckLakeConnectorError(msg) from error
        self._catalog_detached = True

    def _run_statement(self, statement: str) -> None:
        """Run a statement that returns nothing on a cursor of its own."""
        cursor = self.connection.cursor()
        try:
            cursor.execute(statement)
        finally:
            cursor.close()

    def table_ref(self, target_schema_name: str, table_name: str) -> str:
        """The table's qualified name in SQL, its schema and name quoted.

        Both come from the stream name (or the config), so either may hold
        a quote, a space or a dot.
        """
        return (
            f"{self.catalog_name}.{quote_identifier(target_schema_name)}."
            f"{quote_identifier(table_name)}"
        )

    def _check_if_schema_exists(self, target_schema_name: str) -> bool:
        """Check if the schema exists in the catalog, in any case (DUCKLKD-135)."""
        check_schema_query = f"""
        SELECT
            COUNT(*) AS cnt
        FROM information_schema.schemata
            WHERE catalog_name = ?
            AND {fold_case_sql("schema_name")} = ?;
        """  # noqa: S608 (no value in the SQL)
        logger.info(f"Checking if schema {target_schema_name} exists")
        result = self.execute(
            check_schema_query, [self.catalog_name, fold_case(target_schema_name)]
        )
        return result.fetchone()[0] > 0

    def prepare_target_schema(self, target_schema_name: str) -> None:
        """Prepare the schema for the target table."""
        if self._check_if_schema_exists(target_schema_name):
            logger.info(
                f"Schema {target_schema_name} already exists in catalog {self.catalog_name}. Skipping creation."
            )
            return
        logger.info(f"Schema {target_schema_name} does not exist in catalog {self.catalog_name}. Creating schema.")
        create_schema_query = (
            "CREATE SCHEMA IF NOT EXISTS "
            f"{self.catalog_name}.{quote_identifier(target_schema_name)};"
        )
        logger.info(
            f"Preparing schema {target_schema_name} in catalog {self.catalog_name} with query {create_schema_query}"
        )
        self.execute(create_schema_query)

    def stored_table_name(
        self, target_schema_name: str, table_name: str
    ) -> tuple[str, str] | None:
        """The table's schema and name as the catalog spells them; None if absent.

        The catalog keeps a name in the case it was created with, and DuckDB
        resolves ``orders`` to a table created as ``Orders``. Looked up
        exactly, a stream ``orders`` found no table ``Orders``, so it added
        none of its new columns, and their values were dropped (DUCKLKD-135).
        ``information_schema`` is read from DuckDB's copy of the catalog, so
        the case-folded comparison costs no scan of the catalog database. It
        lists one table per name ignoring case, as DuckDB resolves names.
        """
        query = f"""
        SELECT table_schema, table_name
        FROM information_schema.tables
            WHERE table_catalog = ?
            AND {fold_case_sql("table_schema")} = ?
            AND {fold_case_sql("table_name")} = ?;
        """  # noqa: S608 (no value in the SQL)
        found = self.execute(
            query,
            [self.catalog_name, fold_case(target_schema_name), fold_case(table_name)],
        ).fetchone()
        return (found[0], found[1]) if found else None

    def _check_if_table_exists(self, target_schema_name: str, table_name: str) -> bool:
        """Check if the table exists in the target schema, in any case."""
        logger.info(f"Checking if table {table_name} exists")
        return self.stored_table_name(target_schema_name, table_name) is not None

    def get_table_columns(  # type: ignore[override]
        self, target_schema_name: str, table_name: str
    ) -> list[str]:
        """Get the columns of the table."""
        logger.info(f"Getting columns for table {table_name}")
        return list(self.get_table_column_types(target_schema_name, table_name))

    def existing_column_types(
        self, target_schema_name: str, table_name: str
    ) -> dict[str, str]:
        """The table's columns mapped to their types; empty if it doesn't exist."""
        if not self._check_if_table_exists(target_schema_name, table_name):
            return {}
        return self.get_table_column_types(target_schema_name, table_name)

    def has_json_text_strings(
        self,
        target_schema_name: str,
        table_name: str,
        column: str,
        kinds: Iterable[str],
    ) -> bool:
        """Whether a JSON column holds a JSON string that is a container's JSON text.

        Such a string (``"[1,2]"``) is how a key declared an object or array
        was stored before DUCKLKD-123. ``kinds`` names the containers
        (``object``, ``array``); the scan stops at the first match.
        """
        types = ", ".join(f"'{kind.upper()}'" for kind in sorted(kinds))
        value = quote_identifier(column)
        text = f"({value} ->> '$')"
        table = self.table_ref(target_schema_name, table_name)
        query = (
            f"SELECT 1 FROM {table} WHERE json_type({value}) = 'VARCHAR' "  # noqa: S608
            f"AND CASE WHEN json_valid({text}) "
            f"THEN json_type({text}::JSON) IN ({types}) ELSE false END LIMIT 1"
        )
        return self.execute(query).fetchone() is not None

    def cast_findings(  # noqa: PLR0913 (the batch and its columns, then the options)
        self,
        file_location: str,
        casts: Mapping[str, InsertCast],
        key_columns: Sequence[str],
        *,
        live: str | None,
        sample: int,
        merge_keys: bool,
    ) -> CastFindings:
        """What casting a staged batch's values to their columns' types does.

        ``casts`` maps columns to the casts the INSERT applies to them, from
        the types the table has for them, read from the catalog. One query
        over the staged file (see ``insert_casts``), and a second for a
        sample of the keys that merge, only when some do. ``live`` is the
        SQL condition of the rows a load inserts; None for every row.
        ``merge_keys``: whether the load matches rows by key, so key values
        that cast to one key are counted.
        """
        source = quote_literal(file_location)
        query = findings_query(
            source, casts, key_columns, live, sample, merge_keys=merge_keys
        )
        findings = read_findings(self.execute(query).fetchone(), casts)
        if findings.merged_keys is None:
            return findings
        query = merged_keys_query(source, casts, key_columns, live, sample)
        groups = self.execute(query).fetchone()[0]
        return replace(findings, merged_keys=Found(findings.merged_keys.count, groups))

    def get_table_column_types(
        self, target_schema_name: str, table_name: str
    ) -> dict[str, str]:
        """Get the columns of the table mapped to their DuckDB types.

        DESCRIBE rather than ``PRAGMA table_info``, whose table argument is a
        string that can't name a table with a double quote in its name.
        Both report the same type strings.
        """
        get_columns_query = (
            f"DESCRIBE {self.table_ref(target_schema_name, table_name)};"
        )
        logger.info(f"Getting column types for table {table_name}")
        result = self.execute(get_columns_query).fetchall()
        return {col[0]: col[1] for col in result}

    def _add_columns(
        self,
        target_schema_name: str,
        table_name: str,
        columns: list[dict[str, str]],
    ) -> None:
        """Add columns to the table one by one."""
        for col in columns:
            add_column_query = (
                f"ALTER TABLE {self.table_ref(target_schema_name, table_name)} "
                f"ADD COLUMN {quote_identifier(col['name'])} {col['type']};"
            )
            logger.info(
                f"Adding column {col['name']} ({col['type']}) to table {table_name}"
            )
            self.execute(add_column_query)

    @staticmethod
    def _nested_field_additions(
        table_name: str,
        columns: list[dict[str, str]],
        existing: dict[str, tuple[str, str]],
    ) -> list[NestedFieldAddition]:
        """The fields to add to the table's STRUCT columns; refuse what can't load.

        ``existing`` maps lowercased names to the table's (name, type). A
        field the stream declares and a STRUCT doesn't have is added. Refused,
        naming the column or field: an existing STRUCT or LIST column whose
        stream no longer declares its shape (an object without properties, or
        ``nested_types: json``), and a field whose type changed in a way
        staging can't follow (see ``parquet_utils._leaf_fits``). DuckDB can't
        change a nested field's type in place, and changing the whole
        column's type would drop the fields the stream no longer declares.

        Raises:
            ValueError: For a refused column or field.
        """
        additions: list[NestedFieldAddition] = []
        problems: list[str] = []
        for column in columns:
            current = existing.get(column["name"].lower())
            if current is None or not is_nested_type(current[1]):
                continue  # a new column, or an existing scalar or JSON one
            name, table_type = current
            if not is_nested_type(column["type"]):
                problems.append(
                    f"column {name!r} is {table_type}, but the stream now declares "
                    f"{column['type']} (an object without properties, a type "
                    "other than object or array, or nested_types: json)"
                )
                continue
            changes = nested_schema_changes(name, column["type"], table_type)
            additions.extend(changes.additions)
            problems.extend(
                f"field {conflict.path!r} is {conflict.table_type} in the table, "
                f"but the stream declares {conflict.stream_type}"
                for conflict in changes.conflicts
            )
        if problems:
            msg = (
                f"Table {table_name}: {'; '.join(problems)}. DuckDB can't change "
                "a nested column's type in place. Declare the table's types, "
                "load the stream into a new table, or change the table by hand."
            )
            raise ValueError(msg)
        return additions

    def _add_nested_fields(
        self,
        target_schema_name: str,
        table_name: str,
        additions: list[NestedFieldAddition],
    ) -> None:
        """Add fields to STRUCT columns in place, as metadata only."""
        table_ref = self.table_ref(target_schema_name, table_name)
        for addition in additions:
            logger.info(
                "Adding field %s (%s) to table %s",
                addition.path,
                addition.column_type,
                table_name,
            )
            self.execute(
                f"ALTER TABLE {table_ref} ADD COLUMN {addition.sql_path} "
                f"{addition.column_type};"
            )

    @staticmethod
    def _safe_widen_target(current_type: str, desired_type: str) -> str | None:
        """Return desired_type if it safely widens current_type in place, else None.

        Only same-family promotions DuckLake applies as metadata-only changes are
        allowed: integer-family widenings (e.g. INTEGER -> BIGINT) and FLOAT/REAL ->
        DOUBLE. Equal types, narrowings, and cross-family changes (e.g. DOUBLE ->
        BIGINT, VARCHAR -> JSON) return None.
        """
        current = current_type.strip().upper()
        desired = desired_type.strip().upper()
        if current == desired:
            return None
        if current in _INT_TYPE_RANK and desired in _INT_TYPE_RANK:
            if _INT_TYPE_RANK[desired] > _INT_TYPE_RANK[current]:
                return desired_type
            return None
        if current in {"FLOAT", "REAL"} and desired == "DOUBLE":
            return desired_type
        return None

    def _alter_column_type(
        self,
        target_schema_name: str,
        table_name: str,
        column: str,
        new_type: str,
    ) -> None:
        """Widen an existing column's type in place."""
        alter_query = (
            f"ALTER TABLE {self.table_ref(target_schema_name, table_name)} "
            f"ALTER COLUMN {quote_identifier(column)} SET DATA TYPE {new_type};"
        )
        logger.info(f"Widening column {column} to {new_type} in table {table_name}")
        self.execute(alter_query)

    def _reconcile_column_types(
        self,
        target_schema_name: str,
        table_name: str,
        columns: list[dict[str, str]],
        current_types: dict[str, str],
    ) -> None:
        """Widen existing columns whose desired type is wider than the current type.

        current_types is a name->type snapshot taken before columns were added, so
        newly added columns are absent and skipped (already created as desired).
        Names match case-insensitively, as DuckDB identifiers do.
        """
        current_by_name = _by_lower_name(current_types)
        for col in columns:
            current = current_by_name.get(col["name"].lower())
            if current is None:
                continue
            table_column, current_type = current
            new_type = self._safe_widen_target(current_type, col["type"])
            if new_type is not None:
                self._alter_column_type(
                    target_schema_name, table_name, table_column, new_type
                )

    def _create_empty_table(
        self,
        target_schema_name: str,
        table_name: str,
        columns: list[dict[str, str]],
    ) -> None:
        """Create an empty table in the target schema."""
        table_ref = self.table_ref(target_schema_name, table_name)
        columns_ddl = ", ".join(
            f"{quote_identifier(col['name'])} {col['type']}" for col in columns
        )
        create_table_query = f"""
        CREATE TABLE IF NOT EXISTS {table_ref} (
            {columns_ddl}
        );
        """
        logger.info(
            f"Creating table {table_name} in schema {target_schema_name} with query {create_table_query}"
        )
        self.execute(create_table_query)

    def prepare_table( # type: ignore[override]
        self,
        target_schema_name: str,
        table_name: str,
        columns: list[dict[str, str]],
        layout: TableLayout | None = None,
        existing_column_types: dict[str, str] | None = None,
    ) -> dict[str, str]:
        """Prepare the table for the target schema.
        If the table doesn't exist, create it.
        Add missing columns to existing table if necessary.
        Returns every column of the table, in table order, mapped to its type.
        ``existing_column_types`` is the table's columns as the caller has
        just read them (``existing_column_types``), so they aren't read again.
        """
        if existing_column_types is None:
            existing_column_types = self.existing_column_types(
                target_schema_name, table_name
            )
        if not existing_column_types:
            logger.info(f"Table {table_name} does not exist in schema {target_schema_name}. Creating empty table.")
            self._create_empty_table(target_schema_name, table_name, columns)
        else:
            logger.info(
                f"Table {table_name} already exists in schema {target_schema_name}. Checking if columns match..."
            )
            # DuckDB identifiers are case-insensitive: a stream's "id" is the
            # table's existing "ID", and adding it again fails.
            existing_names = _by_lower_name(existing_column_types)
            # Checked before anything changes, so a refused stream leaves the
            # table as it was.
            nested_additions = self._nested_field_additions(
                table_name, columns, existing_names
            )
            new_columns = [
                col for col in columns if col["name"].lower() not in existing_names
            ]
            if new_columns:
                logger.info(f"Adding new columns to table {table_name}: {new_columns}")
                self._add_columns(target_schema_name, table_name, new_columns)
            else:
                logger.info(f"Columns match for table {table_name}. No new columns to add.")
            self._add_nested_fields(target_schema_name, table_name, nested_additions)
            # widen any existing column whose desired type is wider (uses pre-add snapshot)
            self._reconcile_column_types(
                target_schema_name, table_name, columns, existing_column_types
            )

        # Apply the configured partition keys and sort order, if they changed
        if layout is not None:
            self.apply_table_layout(target_schema_name, table_name, layout)

        return self.get_table_column_types(target_schema_name, table_name)

    def _metadata_schema(self) -> str:
        """The quoted schema holding DuckLake's metadata tables.

        Looked up rather than assumed, since it depends on the catalog type
        and META_SCHEMA.
        """
        metadata = f"__ducklake_metadata_{self.catalog_name}"
        found = self.execute(
            "SELECT schema_name FROM duckdb_tables() "  # noqa: S608 (identifiers only)
            f"WHERE database_name = {quote_literal(metadata)} "
            "AND table_name = 'ducklake_partition_column'"
        ).fetchone()
        if found is None:
            msg = f"DuckLake metadata tables not found in {metadata}"
            raise DuckLakeConnectorError(msg)
        return f"{quote_identifier(metadata)}.{quote_identifier(found[0])}"

    @staticmethod
    def _matches_table_sql(stored: tuple[str, str]) -> str:
        """SQL for the metadata rows (``sc``, ``tb``) of a table.

        ``stored`` is the schema and table as the catalog spells them
        (``stored_table_name``), which may differ in case from the stream's
        (DUCKLKD-135). Compared exactly, rather than case-folded, so a
        Postgres catalog is given the filter instead of being scanned whole.
        """
        schema, table = stored
        return (
            f"sc.schema_name = {quote_literal(schema)} "
            f"AND tb.table_name = {quote_literal(table)}"
        )

    def table_inlining_limit(self, target_schema_name: str, table_name: str) -> int:
        """The ``data_inlining_row_limit`` that applies to the table.

        DuckLake keeps the option per table, per schema and globally, the
        narrowest winning, and each wins over the ATTACH's
        ``DATA_INLINING_ROW_LIMIT 0``. With none set, it is that 0.
        """
        rows = self.execute(
            f"SELECT scope, scope_entry, value FROM {self.catalog_name}.options() "  # noqa: S608
            "WHERE option_name = 'data_inlining_row_limit'"
        ).fetchall()
        # The entries name the schema and table as the catalog spells them.
        by_scope = {
            (str(scope).upper(), scope_entry and fold_case(scope_entry)): value
            for scope, scope_entry, value in rows
        }
        for key in (
            ("TABLE", fold_case(f"{target_schema_name}.{table_name}")),
            ("SCHEMA", fold_case(target_schema_name)),
            ("GLOBAL", None),
        ):
            if key in by_scope:
                return int(by_scope[key])
        return 0

    def set_table_inlining_limit(
        self, target_schema_name: str, table_name: str, limit: int
    ) -> None:
        """Set the table's ``data_inlining_row_limit``, kept in the catalog."""
        logger.info(
            "Setting data_inlining_row_limit of table %s to %d", table_name, limit
        )
        self.execute(
            f"CALL {self.catalog_name}.set_option('data_inlining_row_limit', "
            f"{int(limit)}, schema => {quote_literal(target_schema_name)}, "
            f"table_name => {quote_literal(table_name)});"
        )

    def inlined_row_count(self, target_schema_name: str, table_name: str) -> int:
        """How many of the table's current rows are inlined in the catalog.

        Each schema version of the table has its own inlined-data table in
        DuckLake's metadata; a row is current while its ``end_snapshot`` is
        NULL.
        """
        stored = self.stored_table_name(target_schema_name, table_name)
        if stored is None:
            return 0
        m = self._metadata_schema()
        names = self.execute(
            "SELECT it.table_name "  # noqa: S608 (identifiers only)
            f"FROM {m}.ducklake_inlined_data_tables it "
            f"JOIN {m}.ducklake_table tb ON tb.table_id = it.table_id "
            "AND tb.end_snapshot IS NULL "
            f"JOIN {m}.ducklake_schema sc ON sc.schema_id = tb.schema_id "
            "AND sc.end_snapshot IS NULL "
            f"WHERE {self._matches_table_sql(stored)}"
        ).fetchall()
        return sum(
            self.execute(
                f"SELECT count(*) FROM {m}.{quote_identifier(name)} "  # noqa: S608
                "WHERE end_snapshot IS NULL"
            ).fetchone()[0]
            for (name,) in names
        )

    def flush_inlined_data(
        self,
        target_schema_name: str,
        table_name: str,
        *,
        commit: CommitProvenance | None = None,
    ) -> None:
        """Write the table's inlined rows to Parquet."""
        # A transaction of its own, so a run's flush is tagged like its
        # other data commits.
        self._commit(
            commit,
            f"CALL ducklake_flush_inlined_data({quote_literal(self.catalog_name)}, "
            f"schema_name => {quote_literal(target_schema_name)}, "
            f"table_name => {quote_literal(table_name)});",
        )
        logger.info("Flushed the inlined rows of table %s to Parquet", table_name)

    def tag_commits(self, run_id: str) -> None:
        """Tag each data commit from now on as this run's (DUCKLKD-86).

        Every transaction that writes a table's rows (insert, merge, replace,
        ACTIVATE_VERSION deletes, inlined-data flush) then sets DuckLake's
        commit message: author ``COMMIT_AUTHOR``, and extra info whose
        ``run_id`` is this run's, with the commit's provenance when it is
        given (``CommitProvenance``, DUCKLKD-90). ``table_snapshots`` counts
        only this run's snapshots. The tag is part of the transaction's SQL,
        so a retry carries it too, with the commit's own ``commit_id``: a
        retry first looks for it, so a commit that landed is not applied
        twice (``_commit``, DUCKLKD-171). The target tags every run's commits; a
        connector that isn't tagging (one a test drives on a plain DuckDB
        catalog, which has no ``set_commit_message``) writes no message.
        """
        self.run_id = run_id

    def _commit(self, commit: CommitProvenance | None, statements: str) -> None:
        """Run ``statements`` as one data commit, applied at most once.

        When tagging, the commit's extra info carries a ``commit_id`` of its
        own. ``execute`` retries the whole script after a transient error;
        when the error came after the catalog committed (the connection
        dropped before DuckDB heard back), running it again would apply the
        commit twice, appending its rows again. So a retry first looks for
        a snapshot with the ``commit_id``, and stops when it finds one
        (DUCKLKD-171). An untagged connector's commit has no id to look for.
        """
        if self.run_id is None:
            self.execute(f"{self._begin_transaction(commit)}\n{statements}\nCOMMIT;")
            return
        commit_id = uuid.uuid4().hex
        self.execute(
            f"{self._begin_transaction(commit, commit_id)}\n{statements}\nCOMMIT;",
            commit_id=commit_id,
        )

    def _committed(self, commit_id: str) -> bool:
        """Whether a snapshot of this run carries ``commit_id``."""
        found = self._execute_once(
            f"SELECT count(*) FROM {self.catalog_name}.snapshots() "  # noqa: S608
            "WHERE author = ? "
            "AND json_extract_string(commit_extra_info, '$.commit_id') = ?",
            [COMMIT_AUTHOR, commit_id],
        ).fetchone()
        return bool(found and found[0])

    def _begin_transaction(
        self, commit: CommitProvenance | None, commit_id: str | None = None
    ) -> str:
        """``BEGIN TRANSACTION``, then the commit's message when tagging.

        Raises:
            DuckLakeConnectorError: If tagging, and the commit has no
                provenance: its snapshot would go undescribed.
        """
        if self.run_id is None:
            return "BEGIN TRANSACTION;"
        if commit is None:
            msg = "a data commit of a tagged run needs its provenance (commit=)"
            raise DuckLakeConnectorError(msg)
        message = commit.message()
        info = commit.extra_info(self.run_id, commit_id)
        return (
            "BEGIN TRANSACTION;\n"
            f"CALL {self.catalog_name}.set_commit_message("
            f"{quote_literal(COMMIT_AUTHOR)}, {quote_literal(message)}, "
            f"extra_info => {quote_literal(info)});"
        )

    def table_snapshots(
        self, target_schema_name: str, table_name: str
    ) -> TableSnapshots | None:
        """This run's snapshots of the table, and the data files they added.

        A snapshot counts when this run tagged it (``tag_commits``) and its
        changes name the table by id. Another writer's commits, compaction,
        and this run's schema changes (untagged) do not count.

        Returns:
            None if the table doesn't exist or no tagged snapshot changed it.

        Raises:
            DuckLakeConnectorError: If commits are not being tagged.
        """
        if self.run_id is None:
            msg = "table_snapshots needs tag_commits first"
            raise DuckLakeConnectorError(msg)
        stored = self.stored_table_name(target_schema_name, table_name)
        if stored is None:
            return None
        m = self._metadata_schema()
        found = self.execute(
            "SELECT tb.table_id, CAST(tb.table_uuid AS VARCHAR) "  # noqa: S608
            f"FROM {m}.ducklake_table tb "
            f"JOIN {m}.ducklake_schema sc ON sc.schema_id = tb.schema_id "
            "AND sc.end_snapshot IS NULL "
            f"WHERE tb.end_snapshot IS NULL AND {self._matches_table_sql(stored)}"
        ).fetchone()
        if found is None:
            return None
        table_id, table_uuid = found
        snapshot_ids = [
            snapshot_id
            for snapshot_id, changes in self.execute(
                "SELECT snapshot_id, changes "  # noqa: S608
                f"FROM {self.catalog_name}.snapshots() WHERE author = ? "
                "AND json_extract_string(commit_extra_info, '$.run_id') = ?",
                [COMMIT_AUTHOR, self.run_id],
            ).fetchall()
            if _changes_table(changes, table_id)
        ]
        if not snapshot_ids:
            return None
        files, size = self.execute(
            "SELECT count(*), coalesce(sum(file_size_bytes), 0) "  # noqa: S608
            f"FROM {m}.ducklake_data_file "
            "WHERE table_id = ? AND list_contains(?, begin_snapshot)",
            [table_id, snapshot_ids],
        ).fetchone()
        return TableSnapshots(
            snapshot_id=max(snapshot_ids),
            snapshot_count=len(snapshot_ids),
            data_files_added=int(files),
            bytes_added=int(size),
            table_uuid=table_uuid,
            schema=stored[0],
            table=stored[1],
        )

    def get_table_layout(self, target_schema_name: str, table_name: str) -> TableLayout:
        """Read the table's current partition keys and sort order from the catalog.

        DuckDB has no function that reports them, so they are read from
        DuckLake's metadata tables. The metadata schema is looked up rather
        than assumed, since it depends on the catalog type and META_SCHEMA.
        A table that doesn't exist has neither.
        """
        stored = self.stored_table_name(target_schema_name, table_name)
        if stored is None:
            return TableLayout(partition=(), sort=())
        m = self._metadata_schema()
        current_table = (
            f"JOIN {m}.ducklake_table tb ON tb.table_id = info.table_id "
            "AND tb.end_snapshot IS NULL "
            f"JOIN {m}.ducklake_schema sc ON sc.schema_id = tb.schema_id "
            "AND sc.end_snapshot IS NULL "
            "WHERE info.end_snapshot IS NULL "
            f"AND {self._matches_table_sql(stored)}"
        )
        partition_rows = self.execute(
            "SELECT col.column_name, pc.transform "  # noqa: S608 (identifiers only)
            f"FROM {m}.ducklake_partition_info info "
            f"JOIN {m}.ducklake_partition_column pc USING (partition_id, table_id) "
            f"JOIN {m}.ducklake_column col ON col.table_id = pc.table_id "
            "AND col.column_id = pc.column_id AND col.end_snapshot IS NULL "
            f"{current_table} ORDER BY pc.partition_key_index"
        ).fetchall()
        sort_rows = self.execute(
            "SELECT se.expression, se.sort_direction, se.null_order "  # noqa: S608
            f"FROM {m}.ducklake_sort_info info "
            f"JOIN {m}.ducklake_sort_expression se USING (sort_id, table_id) "
            f"{current_table} ORDER BY se.sort_key_index"
        ).fetchall()
        return TableLayout(
            partition=tuple(PartitionKey(*row) for row in partition_rows),
            sort=tuple(
                SortKey(_unquoted(expression), direction, nulls)
                for expression, direction, nulls in sort_rows
            ),
        )

    def apply_table_layout(
        self, target_schema_name: str, table_name: str, layout: TableLayout
    ) -> None:
        """Set the configured partition keys and sort order, if they differ.

        Only a configured part is applied (``None`` leaves the table's own
        layout alone; an empty list removes its keys), and only when it
        differs from the table's current layout: an unchanged
        ``SET PARTITIONED BY`` still adds a snapshot, and an unchanged
        ``SET SORTED BY`` a new sort version too, every run. DuckLake applies
        a new layout to files written after it.
        """
        if layout.partition is None and layout.sort is None:
            return
        current = self.get_table_layout(target_schema_name, table_name)
        table_ref = self.table_ref(target_schema_name, table_name)
        for kind, wanted, have in (
            ("PARTITIONED", layout.partition, current.partition),
            ("SORTED", layout.sort, current.sort),
        ):
            if wanted is None or same_keys(wanted, have):
                continue
            if not wanted:  # an empty list removes the keys
                logger.info("Resetting the %s keys of table %s", kind, table_name)
                self.execute(f"ALTER TABLE {table_ref} RESET {kind} BY;")
                continue
            keys = ", ".join(key.sql() for key in wanted)
            logger.info("Setting table %s %s BY %s", table_name, kind, keys)
            self.execute(f"ALTER TABLE {table_ref} SET {kind} BY ({keys});")

    def _build_columns_sql(
        self,
        file_columns: list[str],
        target_table_columns: list[str],
    ) -> str:
        """The columns an INSERT names, both to fill and to select from the file.

        Every table column the file has, in the table's order and spelling
        (names match case-insensitively, as DuckDB identifiers do). The
        INSERT names them on both sides, so each value goes to its column by
        name: a table column the file lacks is left NULL, and a column list
        that is out of date (another sink added a column since it was read:
        DUCKLKD-124) can't shift values into the wrong columns.

        Raises:
            DuckLakeConnectorError: If the file has none of the table's
                columns, which would leave nothing to insert.
        """
        file_names = {col.lower() for col in file_columns}
        missing = [col for col in target_table_columns if col.lower() not in file_names]
        if len(missing) == len(target_table_columns):
            msg = (
                f"The staged columns {file_columns} include none of the table's "
                f"columns {target_table_columns}, so nothing can be inserted."
            )
            raise DuckLakeConnectorError(msg)
        if missing:
            logger.warning("Columns %s not found in source, left NULL", missing)
        return ", ".join(
            quote_identifier(col)
            for col in target_table_columns
            if col.lower() in file_names
        )

    def insert_into_table(  # noqa: PLR0913 (the batch, then the delete options)
        self,
        file_location: str,
        target_schema_name: str,
        table_name: str,
        file_columns: list[str],
        target_table_columns: list[str],
        *,
        delete_marked_keys: list[str] | None = None,
        key_column_types: dict[str, str] | None = None,
        commit: CommitProvenance | None = None,
    ):
        """Insert data from a parquet file into the table.
        Orders columns by which they appear in the target table.
        If a column is not found in the file, it is inserted as NULL.

        With ``delete_marked_keys`` (the stream's key properties, when
        ``delete_rows_with_deleted_at`` is on), the rows whose keys a staged
        row marks deleted (``_sdc_deleted_at`` set) are deleted, and only
        unmarked rows are inserted, in the same transaction.
        """
        columns_sql = self._build_columns_sql(file_columns, target_table_columns)
        table_ref = self.table_ref(target_schema_name, table_name)
        staged = quote_literal(file_location)
        delete_sql = ""
        if delete_marked_keys:
            staged_keys_sql, key_match_sql = self._build_key_match_sql(
                delete_marked_keys, key_column_types or {}
            )
            delete_sql = (
                f'DELETE FROM {table_ref} AS "target" '  # noqa: S608 (identifiers only)
                f"USING (SELECT {staged_keys_sql} FROM {staged} "
                f'WHERE "{DELETED_AT_COLUMN}" IS NOT NULL) AS "staged" '
                f"WHERE {key_match_sql};"
            )
        live_only = _not_marked(bool(delete_marked_keys))
        insert_sql = f"""
        {delete_sql}
        INSERT INTO {table_ref} ({columns_sql})
        SELECT {columns_sql} FROM {staged}{live_only};
        """  # noqa: S608 (identifiers and staged paths)
        logger.info(f"Inserting into table {table_name} with SQL {insert_sql}")
        self._commit(commit, insert_sql)

    def replace_table_contents(  # noqa: PLR0913 (the files, then one option)
        self,
        staged_files: list[StagedFile],
        target_schema_name: str,
        table_name: str,
        file_columns: list[str],
        target_table_columns: list[str],
        *,
        delete_marked: bool = False,
        commit: CommitProvenance | None = None,
    ) -> None:
        """Replace every row of the table with the rows of the staged files.

        The DELETE and the INSERT run in one transaction, so readers see the
        old rows until the new ones are committed, and a failure leaves the
        old rows in place. With no files, the table is emptied.

        The table gets one row per key, the last one received
        (``_rows_to_load``; DUCKLKD-136). With ``delete_marked``, rows marked
        deleted (``_sdc_deleted_at`` set) are left out after that, so a
        delete in a later batch removes a row an earlier one loaded.

        The files may have different columns, as when a SCHEMA message
        changed the stream during the run (DUCKLKD-124): they are read by
        column name, and ``file_columns`` names the columns of all of them.
        """
        table_ref = self.table_ref(target_schema_name, table_name)
        statements = [f"DELETE FROM {table_ref};"]  # noqa: S608 (identifiers only)
        if staged_files:
            columns_sql = self._build_columns_sql(file_columns, target_table_columns)
            statements.append(
                # Identifiers from the config and local staging paths; no data.
                f"INSERT INTO {table_ref} ({columns_sql}) "  # noqa: S608
                f"SELECT {columns_sql} FROM {self._rows_to_load(staged_files)}"
                f"{_not_marked(delete_marked)};"
            )
        logger.info(
            "Replacing the contents of table %s with %d staged file(s)",
            table_name,
            len(staged_files),
        )
        self._commit(commit, "\n".join(statements))

    @classmethod
    def _rows_to_load(cls, staged_files: list[StagedFile]) -> str:
        """The staged rows an overwrite loads: each key's last one.

        The files are grouped by the keys they were deduplicated by, and each
        group keeps the last row per its keys (``_last_row_per_key``). A
        SCHEMA that changes the keys mid-run starts a new group: rows staged
        under different keys can't be matched, so every group's rows load.
        A keyless group (``overwrite_if_no_pk``) loads every row. The groups
        are combined by column name, so a column a file lacks reads NULL.
        """
        groups: dict[tuple[str, ...], list[str]] = {}
        for staged in staged_files:
            groups.setdefault(staged.keys, []).append(staged.path)
        rows = " UNION ALL BY NAME ".join(
            f"({cls._last_row_per_key(paths, keys)})" for keys, paths in groups.items()
        )
        return f'({rows}) AS "staged_rows"'

    @staticmethod
    def _last_row_per_key(paths: list[str], keys: tuple[str, ...]) -> str:
        """A SELECT of the files' rows, keeping each key's row from the last file.

        Each file holds one row per key already (the in-batch dedup), so a
        single file, or a group without keys, is read as it is. For several
        files, the last file that has each key is found from the key columns
        alone, and only those rows are read in full (a semi-join), so the
        wide columns are never held for a sort or a window: the replace
        streams the rows as the plain read does.

        Keys compare as staged, as the in-batch dedup compares them, with
        NULL equal to NULL as in a merge's IS NOT DISTINCT FROM; a staged
        date-time is an instant, so one sent at two UTC offsets is one key.
        """
        if not keys or len(paths) == 1:
            listed = ", ".join(quote_literal(path) for path in paths)
            return f"SELECT * FROM read_parquet([{listed}], union_by_name = true)"  # noqa: S608
        position = '"__ducklake_staged_file"'
        columns = [quote_identifier(key) for key in keys]

        def numbered(selected: str) -> str:
            return " UNION ALL BY NAME ".join(
                f"SELECT {selected}, {index} AS {position} "  # noqa: S608
                f"FROM {quote_literal(path)}"
                for index, path in enumerate(paths)
            )

        key_list = ", ".join(columns)
        match = " AND ".join(
            [
                *(f'"rows".{c} IS NOT DISTINCT FROM "last".{c}' for c in columns),
                f'"rows".{position} = "last".{position}',
            ]
        )
        return (
            f'SELECT "rows".* EXCLUDE ({position}) '  # noqa: S608
            f'FROM ({numbered("*")}) AS "rows" '
            f"SEMI JOIN (SELECT {key_list}, max({position}) AS {position} "
            f'FROM ({numbered(key_list)}) GROUP BY ALL) AS "last" ON {match}'
        )

    def delete_other_versions(
        self,
        target_schema_name: str,
        table_name: str,
        version: int,
        *,
        commit: CommitProvenance | None = None,
    ) -> None:
        """Delete the rows whose table version is not the given one, in one transaction.

        Rows without a version (loaded before versions were recorded) are
        deleted too: after a full refresh, the table holds that version only.
        """
        table_ref = self.table_ref(target_schema_name, table_name)
        delete_sql = (
            f'DELETE FROM {table_ref} WHERE "{VERSION_COLUMN}" '  # noqa: S608 (identifiers only)
            f"IS DISTINCT FROM {int(version)};"
        )
        logger.info("Deleting rows of %s not in version %s", table_name, version)
        self._commit(commit, delete_sql)

    def mark_other_versions_deleted(
        self,
        target_schema_name: str,
        table_name: str,
        version: int,
        *,
        commit: CommitProvenance | None = None,
    ) -> None:
        """Soft-delete the rows whose table version is not the given one.

        Sets their ``_sdc_deleted_at`` to the current time in one transaction,
        keeping the time of rows already marked deleted. Rows without a
        version are marked too, as in ``delete_other_versions``. In the UTC
        session (``SESSION_TIME_ZONE``), a TIMESTAMP column gets the UTC
        wall-clock time, and a TIMESTAMPTZ column the instant.
        """
        table_ref = self.table_ref(target_schema_name, table_name)
        update_sql = (
            f'UPDATE {table_ref} SET "{DELETED_AT_COLUMN}" = now() '  # noqa: S608 (identifiers only)
            f'WHERE "{VERSION_COLUMN}" IS DISTINCT FROM {int(version)} '
            f'AND "{DELETED_AT_COLUMN}" IS NULL;'
        )
        logger.info(
            "Marking rows of %s not in version %s as deleted", table_name, version
        )
        self._commit(commit, update_sql)

    @staticmethod
    def _build_key_match_sql(
        key_properties: list[str], key_column_types: dict[str, str]
    ) -> tuple[str, str]:
        """Build the SQL that matches merge keys between the table and the batch.

        Returns the staged key columns to select (each cast to the table's
        type) and the join condition, used as::

            DELETE FROM t AS "target"
            USING (SELECT CAST("id" AS BIGINT) AS "id" FROM 'batch.parquet') AS "staged"
            WHERE "target"."id" IS NOT DISTINCT FROM "staged"."id"

        Each key column is compared on its own, so composite keys can't collide.
        Concatenating them (``tenant || id``) made ('1', '23') match ('12', '3').

        Keys compare with IS NOT DISTINCT FROM, so a NULL key value matches
        NULL. The in-batch dedup already treats NULL keys as equal; with ``=``
        or ``IN`` a NULL-key row was never deleted and every re-merge appended
        another copy.

        Each staged key is cast to the table column's actual type, the same cast
        INSERT applies, so a staged value compares equal to the row it produced:
        - Staged strings can't be compared with a TIMESTAMP, DATE, TIME or UUID
          column in an IN clause at all (binder error).
        - A REAL column holds 0.1 as 0.10000000149; uncast, the staged float64
          0.1 never matches it.
        - Casting to the stream's declared type instead fails for existing
          tables whose column type differs, e.g. a TIMESTAMP column for a
          stream that now declares timestamptz.
        A key with no known type is compared uncast.
        """
        staged_columns, conditions = [], []
        for key_name in key_properties:
            column = quote_identifier(key_name)
            key_type = key_column_types.get(key_name)
            staged = f"CAST({column} AS {key_type})" if key_type else column
            staged_columns.append(f"{staged} AS {column}")
            conditions.append(
                f'"target".{column} IS NOT DISTINCT FROM "staged".{column}'
            )
        return ", ".join(staged_columns), " AND ".join(conditions)

    def merge_into_table(
        self,
        file_location: str,
        target_schema_name: str,
        table_name: str,
        file_columns: list[str],
        target_table_columns: list[str],
        key_properties: list[str],
        key_column_types: dict[str, str] | None = None,
        *,
        delete_marked: bool = False,
        commit: CommitProvenance | None = None,
    ):
        """Merge data from a parquet file into the table using DELETE+INSERT.

        With ``delete_marked`` (``delete_rows_with_deleted_at``), a staged row
        marked deleted (``_sdc_deleted_at`` set) deletes its key's row and
        isn't inserted, in the same transaction.

        We first delete rows in the target table that match the source (based on key_properties),
        then insert all rows from the source file.

        ``key_column_types`` maps each key column to the table's actual column
        type (as read from the table), so staged key values can be cast to it
        before comparison.

        Note: MERGE INTO is not used due to issues with partitioned tables.
        See: https://github.com/duckdb/ducklake/issues/643
        """
        columns_sql = self._build_columns_sql(file_columns, target_table_columns)
        staged_keys_sql, key_match_sql = self._build_key_match_sql(
            key_properties, key_column_types or {}
        )
        if len(key_properties) > 1:
            logger.info(
                f"Multiple key properties detected: {key_properties}, "
                "merging on composite key"
            )

        # Build the atomic merge operation
        table_ref = self.table_ref(target_schema_name, table_name)
        staged = quote_literal(file_location)
        combined_sql = f"""
        DELETE FROM {table_ref} AS "target"
        USING (SELECT {staged_keys_sql} FROM {staged}) AS "staged"
        WHERE {key_match_sql};
        INSERT INTO {table_ref} ({columns_sql})
        SELECT {columns_sql} FROM {staged}{_not_marked(delete_marked)};
        """  # noqa: S608 (identifiers and staged paths)

        logger.info(f"Executing atomic merge operation on table {table_name}")
        logger.info(f"Merge SQL: {combined_sql}")

        self._commit(commit, combined_sql)

    def json_to_ducklake_schema(
        self,
        schema: dict,
        date_time_type: str = "timestamptz",
        nested_types: str = "native",
    ) -> list[dict[str, str]]:
        """Convert a JSON schema to an array of dictionaries with column name and type.
        Example Output: [{'name': 'id', 'type': 'INTEGER'}, {'name': 'name', 'type': 'STRING'}]

        ``date_time_type`` is the type of unhinted date-time properties, and
        ``nested_types`` says whether shaped objects and arrays are STRUCT and
        LIST columns (see ``JSONSchemaToDuckLake``). The warnings below name a
        nested field by its path (``o.items[].price``).
        """
        ducklake_schema = []
        converter = JSONSchemaToDuckLake(
            date_time_type=date_time_type, nested_types=nested_types
        )
        for column_name, column_schema in schema.items():
            for prop_name, prop_schema in _schema_leaves(
                column_name, column_schema, nested=nested_types == "native"
            ):
                self._warn_on_text_kept(prop_name, prop_schema)
            ducklake_schema.append(
                {
                    "name": column_name,
                    "type": str(converter.to_sql_type(column_schema)),
                }
            )
        return ducklake_schema

    @staticmethod
    def _warn_on_text_kept(prop_name: str, prop_schema: dict) -> None:
        """Warn about a property whose text is kept, naming it and the fix."""
        if is_unsized_singer_decimal(prop_schema):
            logger.warning(
                "Property %r is an x-singer.decimal string without a usable "
                "precision and scale (precision=%r, scale=%r); loading it as "
                "VARCHAR so every digit is kept. Declare both as integers to "
                "load it as DECIMAL.",
                prop_name,
                prop_schema.get("precision"),
                prop_schema.get("scale"),
            )
        if is_binary_hint(prop_schema) and not declares_base64_binary(prop_schema):
            logger.warning(
                "Property %r declares x-sql-datatype %r but no contentEncoding, "
                "so how its text stands for bytes is unknown; keeping its text "
                "as sent. Add contentEncoding: base64 to load it as BLOB.",
                prop_name,
                prop_schema.get("x-sql-datatype"),
            )

    def close(self) -> None:
        """Close the database connection."""
        if self._connection is not None:
            logger.info("Closing DuckDB connection")
            self._connection.close()
            self._connection = None
            self._catalog_detached = False

    def __enter__(self) -> DuckLakeConnector:
        """Context manager entry."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit."""
        self.close()
