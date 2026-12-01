# target-ducklake and target-iceberg: Feature Parity

As of 2026-10-21 · Paul Caron

This is a two-way capability comparison of the two xflow Singer targets: what each one does, what the other lacks, and where they behave differently for the same tap. It replaces the one-way B list in [target-ducklake-gap-list.md](target-ducklake-gap-list.md) for anything comparing the two targets, and was done before DUCKLKD-38 so the comparison could shape its config design.

**Compared:**
- target-ducklake `xflow_dev` at `5a5a7c2`: DuckDB 1.5.2, singer-sdk 0.46.4.
- target-iceberg (`~/checkout/xflow.ai/target-iceberg`) at `ff0b9c2`: PyIceberg 0.12.0, singer-sdk 0.54.7.

Each side was inventoried from its code against the same checklist, with `file:line` evidence. A config key that is declared but never read counts as "declared only".

**Status key:** ✅ supported · ◐ partial · ⚠ declared only (accepted in config, not implemented) · ✗ not supported.

## Summary

- **target-ducklake gaps relative to target-iceberg.** 17 already had board issues. This evaluation filed 9 more, DUCKLKD-84 to 92. One is a bug: an `x-singer.decimal` string without precision is silently rounded to 3 places (DUCKLKD-84, fixed 2026-10-26: such a string is now VARCHAR, as in target-iceberg).
- **target-iceberg gaps relative to target-ducklake.** These are recorded here and not filed: issues go on our board only.
  - three per-stream settings that are accepted but never applied (`sort_order`, `write_mode`, `key_properties`);
  - no `anyOf`/`oneOf`/`allOf`;
  - no handling of nullable keys;
  - STATE emitted while a full refresh is still staged;
  - no transient-error retry.
- **Divergences that matter for xflow.** The same tap gives different tables in the two targets:
  - column names (raw vs conformed, unless `conform_column_names` is on);
  - `hard_delete` semantics and default;
  - schema routing;
  - the batch-size setting's name.

## Two-way matrix

| Area | Capability | target-ducklake | target-iceberg | Gap / board |
| --- | --- | --- | --- | --- |
| **Load** | append | ✅ per-batch transaction | ✅ one snapshot per batch | — |
| | upsert / merge | ✅ DELETE+INSERT, keys cast to the column type | ✅ `table.upsert`, copy-on-write by default | — |
| | atomic overwrite / full refresh | ✅ staged batches, one replace transaction at the end; STATE held until commit | ✅ staging branch, one pointer swap; STATE can be emitted before the swap | Iceberg: STATE before swap |
| | per-stream load method / keys | ✓ `load_method` or `write_mode`, `key_properties` (DUCKLKD-41) | ⚠ `write_mode`, `key_properties` declared, never read | target-iceberg |
| **Deletes** | ACTIVATE_VERSION | ✅ retires other versions (soft by default, `hard_delete` removes); needs `add_record_metadata` | ✅ branch staging with either message placement | — (different models) |
| | `_sdc_deleted_at` row deletes (CDC) | ✅ a tap-declared column is kept; rows deleted with `delete_rows_with_deleted_at` (opt-in), in the batch's transaction (DUCKLKD-23) | ◐ kept and warned, not applied | target-iceberg |
| | delete strategies (copy-on-write, merge-on-read) | n/a: DELETE+INSERT | ✅ per stream, merge-on-read gated by an acknowledgement | — |
| **Keys** | in-batch dedup, last wins | ✅ append and merge | ✅ upsert only | — |
| | composite keys | ✅ per-column match | ✅ | — |
| | NULL key values | ✅ NULL matches NULL | ◐ a nullable key is dropped from identifiers, then upsert refuses | Iceberg |
| | key type handling | ✅ staged keys cast to the table type | ◐ dedup compares raw values | Iceberg |
| **Types** | decimals | ✅ exact decimal128, rounding reported; `x-singer.decimal` without integer precision and scale becomes exact VARCHAR, as in target-iceberg (DUCKLKD-84) | ✅ exact; an unbounded decimal becomes exact string | — |
| | decimals inside JSON | ✅ exact JSON number, every digit kept (DUCKLKD-22) | ✅ exact string | Divergence (number vs string) |
| | `x-sql-datatype` hints | ✅ wider vocabulary (MySQL unsigned, `datetime2`, unsized numeric); hints that conflict with the JSON type are ignored with a warning | ✅ core vocabulary; `timetz` maps to time with a warning; binary | — |
| | `date-time` default | ✅ TIMESTAMPTZ; a value without an offset is read as UTC; `date_time_type: timestamp` (global or per stream) gives wall-clock TIMESTAMP; existing TIMESTAMP columns keep their type (DUCKLKD-89) | timestamptz (UTC) | — (aligned) |
| | objects / arrays | ✅ native STRUCT / LIST when properties/items are declared (`nested_types: native`, the default); JSON text otherwise, or with `json` (DUCKLKD-85) | ✅ native struct / list when properties/items are declared; JSON text otherwise | — (aligned) |
| | `anyOf` / `oneOf` / `allOf` | ✅ first typed branch, wrapper hint carried | ✗ string with a warning | Iceberg |
| | multi-type | ✅ VARCHAR, exact text | ◐ string with a warning | — |
| | a number its column would round (extra fraction digits, a fraction for an integer) | ✅ `value_type_checking`: `permissive` (default) rounds as DuckDB's DECIMAL cast, with a warning (a key warning says records merge); `strict` fails naming column and value (DUCKLKD-97, DUCKLKD-99) | ◐ strict only: Arrow refuses a decimal rescale; no setting | Divergence (no shared setting) |
| | `type_source` (all-string taps) | ✅ per stream, same keys and type names; `on_error` `raise`/`null`/`string`. Numbers must be exactly a number (ASCII digits) once a currency symbol or ISO 4217 code, spaces and grouped thousands commas are removed: `(5)`, `1,5`, `12abc`, `NOT 5` go to `on_error`. A time without a pattern needs colons (`20240301` isn't 20:24:03). A value out of BIGINT or DECIMAL(38, 9) range goes to `on_error`; a fraction for an integer, a tenth fraction digit, or a time of day for a date is dropped under permissive `value_type_checking` and goes to `on_error` under strict. A blank, bad or lossy key (`7.5` for an integer key) fails under `raise` and `null`, whatever `value_type_checking` says (a NULL or truncated key would merge or delete other records' rows); `string` keeps its text. A week without its day and a date-time separator other than `T` or a space are refused; more than 6 fraction digits of a second are lossy. `on_error: string` makes the typed columns VARCHAR. BATCH records are converted too (DUCKLKD-43) | ✅ per stream, `on_error` policy. Numbers keep only digits, sign, point and `e` (`(5)` → 5, `1,5` → 15, `abc1def2` → 100, `NOT 5` → 5); a time reads `20240301` as 20:24:03.01; `on_error: null` can make NULL keys; range is checked at write; `string` keeps raw text in the typed column | Divergence (number parsing, `on_error: string`) |
| | binary (`contentEncoding: base64`) | ✅ BLOB, strict decode; a binary hint alone keeps text with a warning; text into an existing BLOB column and identity partitions on BLOB are refused (DUCKLKD-91) | ✅ strict decode | — (aligned) |
| **Schema** | add columns | ✅ | ✅ (refused on upsert tables with rows: a PyIceberg limit) | Iceberg (upstream limit) |
| | type widening | ◐ int family, float→double | ◐ accepts an already-wider table; never alters | — |
| | name conforming | ✅ opt-in `conform_column_names` (default off): SDK `conform_name` parity pinned by a test against the singer-sdk, lossy-rename warning, clash detection; keys, partition and sort columns by either name; STRUCT fields kept; truncation to 63 on Postgres after (DUCKLKD-87) | ✅ SDK `conform_name` parity, clash detection; always on | Divergence by default (opt-in) |
| | case handling | ✅ case-insensitive matching | ✅ lowercased | — |
| **Layout** | partition transforms | ✅ identity, year–hour, bucket (DUCKLKD-38); no truncate/void in DuckLake 1.5.2 | ✅ identity, year–hour, bucket, truncate, void | — |
| | when applied | at creation, then only when changed (DUCKLKD-38) | at creation only | — (deliberate difference) |
| | sort order | ✅ `sort_order` (DUCKLKD-38) | ⚠ `sort_order` declared, never applied | Iceberg |
| | shared `table-config.json` | ✅ version 2 only, as Zamboni v0.7.0; `partition` and sort-mode `ordering`; pinned to Zamboni's spec by contract tests (DUCKLKD-94) | ◐ `partition` only, version 1 only, so a v2 file's partitions are silently not applied (being fixed there) | Iceberg |
| | small-file control | ✅ data inlining opt-in (`data_inlining_row_limit`), flushed at `inlined_data_flush_rows`; off for nested tables (DUCKLKD-39, DUCKLKD-110) | ✗ (format v2, object-storage layout) | — (DuckLake ahead) |
| **Catalog & storage** | catalog types | Postgres, SQLite, MySQL, DuckDB | REST, SQL | — |
| | catalog auth | password in URL | OAuth2, bearer token, TLS settings | DuckLake · DUCKLKD-26 |
| | storage | S3, GCS, local | S3 (endpoint, path-style), GCS, Azure, file, catalog-vended | DuckLake · DUCKLKD-24, **88** |
| | keyless identity | ✗ anonymous fallback | ◐ ambient credentials | DuckLake · DUCKLKD-25 |
| **Safety** | tenant guard | ✗ | ✅ warehouse and location checks | DuckLake · DUCKLKD-27 |
| | secret redaction | ◐ SQL in errors | ✅ | DuckLake · DUCKLKD-28 |
| | fail-closed startup checks | ◐ | ✅ | DuckLake · DUCKLKD-29 |
| | stream→table collisions | ✅ warned once per pair (naming different partition, sort or inlining settings); refused for different keys (as final column names, unordered) or a full refresh (overwrite, `overwrite_if_no_pk`, a retiring `ACTIVATE_VERSION`); null-mapped streams get no sink, so they claim nothing and their table is never created, written, replaced or retired (DUCKLKD-127); sinks of one table drain in turn (DUCKLKD-44) | ✅ warned; refused for different keys or a full refresh | — |
| **Transactions** | STATE vs commits | ✅ held during an overwrite | ◐ SDK default; early during a full refresh | Iceberg |
| | commit-conflict retry | ✅ DuckLake-native (`ducklake_max_retry_count`) | ✅ 8 attempts with jitter | — |
| | transient-error retry | ✅ IO / connection errors in `execute()` | ✗ commit conflicts only | Iceberg |
| | parallel drains | ✅ waits for all before raising; SQLite serial | SDK default (raises first error early) | Iceberg (see DUCKLKD-79) |
| **Throughput** | Singer BATCH messages | ✓ jsonl/parquet, local or fsspec URLs; read and cast by DuckDB, never row by row in Python, and staged as a batch of records (flattening, conforming, merges, deletes) (DUCKLKD-40, DUCKLKD-119); stream map transforms and `type_source` refused, `validate_records` not applied | ◐ jsonl/parquet; bypasses conforming and coercion | Iceberg |
| | batch size setting | ✓ `batch_size_rows` (`max_batch_size` deprecated; DUCKLKD-92) | `batch_size_rows` | Same |
| **Observability** | write-completed events | ✓ one `writeCompleted` per table after a completed run, Zamboni's contract 1.0, same `nats` keys; DuckLake snapshot id; `warehouse` defaults to `data_path` (DUCKLKD-86) | ✅ CloudEvents over NATS | Same |
| | snapshot provenance | ✗ | ✅ snapshot summary keys | DuckLake · **DUCKLKD-90** |
| | health warnings | ◐ ad hoc | ✅ (merge-on-read delete ratio, unpartitioned create, …) | DuckLake · DUCKLKD-34 |
| **Maintenance** | compaction, expiry, cleanup | ✗ | ✗ (delegated to a separate maintainer) | DuckLake · DUCKLKD-33, 35 |
| **Integration** | spec.json, plugin declaration | ✅ `spec.json` generated from `config_jsonschema` (form-only metadata in `admin_spec.py`), `plugin-declaration.yml` from `meltano.yml`; tests keep both current and `meltano.yml` in step with the schema (names, kinds, defaults, secrets), validated against Meltano's schema (DUCKLKD-42) | ✅ generated declaration; hand-written spec, parity-tested | Same |
| | dev stack, CI integration tests | ✗ (SQLite catalog tests only) | ✅ Lakekeeper, Postgres, MinIO, NATS in CI | DuckLake · DUCKLKD-30, 31 |
| | singer-sdk | 0.46.4 | 0.54.7 | DuckLake (gap-list B14) |

## Gaps in target-iceberg

These are recorded here for target-iceberg's own tracker and are not filed on the DUCKLKD board.

1. **Per-stream settings accepted but never applied.** `sort_order`, `write_mode` and `key_properties` in `stream_defaults`/`stream_overrides` are declared (target.py:112-157) and advertised in the README and design docs, but nothing reads them. The test that claims to cover `write_mode` (tests/test_upsert.py:270-289) only checks that it is unset. `write_mode` is the worst of the three: a stream set to `write_mode: upsert` under `load_method: append-only` silently appends and duplicates every key (confirmed by the target-iceberg agent, 2026-10-21).
2. **STATE during a staged full refresh.** A mid-run drain commits to the staging branch and can emit STATE before the swap makes the data visible. target-ducklake holds STATE until its overwrite commits (DUCKLKD-20).
3. **`anyOf` / `oneOf` / `allOf`.** They become string columns with a warning; target-ducklake takes the first typed branch (DUCKLKD-60/65).
4. **Nullable keys.** A key the tap declares nullable is dropped from the identifier fields, and upsert then refuses. target-ducklake refuses a null key, in any key property, as a PostgreSQL primary key does (DUCKLKD-156; it matched NULL keys before, DUCKLKD-49).
5. **Transient errors.** Only commit conflicts are retried; network errors fail the run.
6. **Parallel-drain failures.** The SDK raises the first error while other drains run; target-ducklake found this can abort the process (exit 134, Python 3.12) and waits for every drain (DUCKLKD-79). target-iceberg uses the SDK drain on Python ≥ 3.12, so the same abort may apply; not checked there.
7. **Smaller items.** In-batch dedup compares raw values (`"1"` vs `1`); `py-io-impl` is read but not declared; stale comments on `delete_strategy`; BATCH files skip `type_source` coercion (here they refuse it).

**Two different "write modes".** In xflow, "write mode" per table means Iceberg's `write.delete.mode`/`write.update.mode` table properties. target-iceberg sets them from the per-stream `delete_strategy` (`copy_on_write` or `merge_on_read`; sinks.py:273-279, 535-546), and that works. target-iceberg's per-stream `write_mode` is a different, Singer-level idea: a per-stream override of `load_method` (append, upsert, overwrite), and it is the dead key above. For target-ducklake:
- **`write_mode` is a cautionary tale.** target-ducklake rejects it at startup (DUCKLKD-38), pointing to DUCKLKD-41, so it can't silently fall back to the global `load_method`. DUCKLKD-41 must honour any per-stream load method it accepts, or reject it.
- **`delete_strategy` has no DuckLake counterpart.** A DuckLake DELETE (and so a merge) always writes delete files that readers apply, which is merge-on-read; rewriting them away is maintenance (DUCKLKD-33). Since DUCKLKD-94, target-ducklake accepts and ignores `delete_strategy` and `merge_on_read_maintenance_acknowledged` (logged), so a shared config works.

**Shared config (DUCKLKD-94).** A target-iceberg config now loads on target-ducklake: Iceberg-only settings (`delete_strategy`, `on_error` without `type_source`, partition `name`, `truncate`/`void` entries, `zorder`) are ignored with a log line, and settings that change what is loaded (`write_mode`, `key_properties`, `type_source`) are rejected naming DUCKLKD-41/43. Since DUCKLKD-41, `write_mode` and `key_properties` are applied, and since DUCKLKD-43 `type_source` and `on_error` are too. `table_config` reads Zamboni's version 2 only; Zamboni v0.7.0 refuses version 1, so accepting it would make a "shared" file work in one place only. target-ducklake vendors Zamboni's published spec in `tests/contracts/` and asserts `TABLE_CONFIG_VERSION = 2`, target-iceberg's vendor-and-assert-version pattern; target-iceberg's own reader is v1-only and its agent is fixing that.

## Divergences for xflow

Each of these is a design choice in one target; xflow sees different tables for the same tap. Aligning them is a product decision, so the target-ducklake side is filed as opt-in settings.

| Divergence | target-ducklake | target-iceberg | Issue |
| --- | --- | --- | --- |
| column names | as sent by default; conformed with `conform_column_names` (off by default: it renames existing tables' columns; a renamed key column of an existing table fails the stream, as a merge would load every row again); truncated to 63 on Postgres | conformed (lowercase, `_` separators) | opt-in (DUCKLKD-87) |
| `hard_delete` | SDK default false; ACTIVATE_VERSION soft-deletes unless true | default true; `false` refused | — (document) |
| schema routing | `default_target_schema`, else derived from `schema-table` stream names | `default_target_schema`, default `elt_raw` | — (document) |
| batch size | `batch_size_rows` (`max_batch_size` deprecated) | `batch_size_rows` | aligned (DUCKLKD-92) |
| writeCompleted event | `snapshot_id` is a DuckLake snapshot; `warehouse` is the `warehouse` setting, else `data_path`; counts from the run's own commits, tagged with a run id in DuckLake's commit message (schema changes not counted); no `catalog_uri` (the catalog URL may hold a password); `nats-py[nkeys]` is the optional `nats` extra; `tls: true` refuses a server without TLS | Iceberg snapshot; the configured warehouse; counts from the run's own commits; `nats-py` always installed | DUCKLKD-86 (by design) |
| per-stream config | `stream_defaults` / `stream_overrides` (DUCKLKD-38); `partition_fields` still accepted; target-iceberg's keys accepted (DUCKLKD-94) | `stream_defaults` / `stream_overrides` | aligned |

## For DUCKLKD-38

- **Config shape:** use target-iceberg's per-stream `stream_defaults` / `stream_overrides` with `partition: [{column, transform, num_buckets, name}]` and `sort_order` (decided 2026-10-21). Keep `partition_fields` working as the older form.
- **Transforms:**
  - identity, year, month, day, hour and bucket map directly;
  - reject `truncate` and `void` with a clear error, since DuckLake 1.5.2 has neither ("Unsupported partition function truncate");
  - unlike target-iceberg, do implement `sort_order`.
- **Apply on change only.** Re-applying an unchanged layout adds a snapshot every run (partitions), and for sort order a new sort-spec version too. So compare with the table's current layout and alter only on a difference.
- **When to apply:** target-iceberg sets the layout at creation only. DuckLake evolves partitioning and sort order cheaply (metadata only, applies to new files), so applying a changed layout to an existing table is a reasonable difference. Document it.
