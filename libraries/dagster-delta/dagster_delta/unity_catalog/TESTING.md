# Unity Catalog IO manager: test plan

Manual test plan for `UnityCatalogPolarsIOManager` / `UnityCatalogPyarrowIOManager` against a real
Databricks workspace. The automated test suite (`dagster_delta_tests/unity_catalog`) runs against an
in-memory Unity Catalog and a fake SQL warehouse; this plan covers what can only be verified on a real
workspace.

How to use this document:

1. Prepare the [test environment](#test-environment).
2. Work through the [tracker](#tracker): tick a box when a test passes, and record anything noteworthy in the
   [results log](#results-log).
3. Each test ID links to its steps and expected result below.

Legend: **[P]** = priority (run first), **[S]** = security relevant.

---

## Tracker

### Setup

- [ ] [SET-1](#set-1-install) Install the branch build
- [ ] [SET-2](#set-2-test-objects) Create the test objects

### Authentication

- [ ] [AUTH-1](#auth-1-personal-access-token) **[P]** Personal access token
- [ ] [AUTH-2](#auth-2-token-generator) **[P]** Token generator
- [ ] [AUTH-3](#auth-3-token-generator-on-long-running-runs) Token generator on long-running runs
- [ ] [AUTH-4](#auth-4-oauth-machine-to-machine) OAuth machine-to-machine (service principal)
- [ ] [AUTH-5](#auth-5-microsoft-entra-id-service-principal) Microsoft Entra ID service principal
- [ ] [AUTH-6](#auth-6-managed-identity--cli-login) Managed identity / CLI login
- [ ] [AUTH-7](#auth-7-ambient-credentials-are-ignored) Ambient credentials are ignored
- [ ] [AUTH-8](#auth-8-conflicting-settings-are-rejected) Conflicting settings are rejected
- [ ] [AUTH-9](#auth-9-warehouse-id-formats) Warehouse ID formats

### Reads

- [ ] [READ-1](#read-1-direct-read) **[P]** Direct read of an external table
- [ ] [READ-2](#read-2-warehouse-read) **[P]** Warehouse read (`read_mode="warehouse"`)
- [ ] [READ-3](#read-3-auto-mode-routing) **[P]** `auto` mode routing per table type
- [ ] [READ-4](#read-4-row-filters-and-column-masks) **[P][S]** Row filters and column masks are never read directly
- [ ] [READ-5](#read-5-direct-mode-refuses-ineligible-tables) `read_mode="direct"` refuses ineligible tables
- [ ] [READ-6](#read-6-read-only-configuration) Read-only configuration (no `root_uri`)
- [ ] [READ-7](#read-7-dtype-parity) **[P]** Dtype parity between direct and warehouse reads
- [ ] [READ-8](#read-8-columns-predicate-and-table_version) `columns`, `predicate` and `table_version`
- [ ] [READ-9](#read-9-upstream-metadata-defaults) Upstream metadata defaults (`catalog`, `schema`, `table`, `columns`, `predicate`)
- [ ] [READ-10](#read-10-time-partitions) **[P]** Time partitions (`date`, `timestamp`, `timestamp_ntz`)
- [ ] [READ-11](#read-11-static-and-multi-dimensional-partitions) Static and multi-dimensional partitions
- [ ] [READ-12](#read-12-partition-keys-with-quotes-and-backslashes) Partition keys with quotes and backslashes
- [ ] [READ-13](#read-13-string_partition_fallback) `string_partition_fallback`
- [ ] [READ-14](#read-14-unmappable-column-types) Unmappable / uncastable column types
- [ ] [READ-15](#read-15-debug-limit) `debug_limit` on both read paths
- [ ] [READ-16](#read-16-lazyframe-inputs) `LazyFrame` inputs
- [ ] [READ-17](#read-17-large-warehouse-results) Large warehouse results

### Writes

- [ ] [WRITE-1](#write-1-new-table-is-written-and-registered) **[P]** New table is written and registered
- [ ] [WRITE-2](#write-2-repeated-write-is-idempotent) **[P]** Repeated write runs no statements
- [ ] [WRITE-3](#write-3-write-modes) **[P]** Write modes
- [ ] [WRITE-4](#write-4-schema-evolution-and-metadata-sync) **[P]** Schema evolution and metadata sync
- [ ] [WRITE-5](#write-5-sync_metadata-modes) `sync_metadata` modes
- [ ] [WRITE-6](#write-6-table-and-column-comments) Table and column comments
- [ ] [WRITE-7](#write-7-primary-key) Primary key
- [ ] [WRITE-8](#write-8-table-remains-writable-after-ddl) **[P]** Table remains writable after DDL
- [ ] [WRITE-9](#write-9-existing-table-at-its-catalog-location) Existing table is written at its catalog location
- [ ] [WRITE-10](#write-10-unsupported-tables-are-rejected) **[P]** Managed tables, views and other types are rejected
- [ ] [WRITE-11](#write-11-locations-outside-the-configured-storage) Locations outside the configured storage are rejected
- [ ] [WRITE-12](#write-12-table-not-visible-to-the-principal) **[S]** Table not visible to the principal
- [ ] [WRITE-13](#write-13-missing-warehouse-and-register_tablesfalse) Missing warehouse and `register_tables=False`
- [ ] [WRITE-14](#write-14-missing-privileges) Missing privileges
- [ ] [WRITE-15](#write-15-partitioned-writes-in-parallel) Partitioned writes in parallel (known issue TD-1)

### Errors and operations

- [ ] [ERR-1](#err-1-not-found-and-permission-errors) Not-found and permission errors name the principal
- [ ] [OPS-1](#ops-1-metadata-lookups-do-not-use-the-warehouse) Metadata lookups do not use the SQL warehouse
- [ ] [OPS-2](#ops-2-stopped-warehouse) Behaviour with a stopped warehouse
- [ ] [OPS-3](#ops-3-asset-metadata) Asset metadata is informative

### Migration from `dagster-unity-catalog-polars`

- [ ] [MIG-1](#mig-1-drop-in-configuration) **[P]** Drop-in configuration
- [ ] [MIG-2](#mig-2-result-parity) **[P]** Result parity with the old input manager
- [ ] [MIG-3](#mig-3-debug-input-manager) Debug input manager replacement

---

## Test environment

### What you need

| Item | Notes |
|---|---|
| Databricks workspace with Unity Catalog | Workspace URL |
| SQL warehouse | ID or HTTP path. A classic (non-serverless) warehouse is useful for OPS-2. |
| A principal for the tests | Ideally a non-admin identity, so permission behaviour is realistic. |
| A test catalog and schema | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` for the principal. |
| An external location | Covers a storage path for new tables (`root_uri`); `CREATE EXTERNAL TABLE` for the principal. |
| Storage credentials | Read/write access to that storage path, for `storage_options`. |
| A second principal or an admin | To create objects the test principal cannot see or own (READ-4, WRITE-12). |

### Base configuration

All tests use this configuration unless stated otherwise. Placeholders are in `<angle brackets>`.

```python
from dagster import EnvVar
from dagster_delta import AzureConfig  # or S3Config / GcsConfig
from dagster_delta.unity_catalog import DatabricksConfig, UnityCatalogPolarsIOManager

io_manager = UnityCatalogPolarsIOManager(
    catalog="<test_catalog>",
    root_uri="<storage URI covered by the external location>",
    storage_options=AzureConfig(account_name="<account>", ...),
    databricks=DatabricksConfig(
        workspace_url="<workspace URL>",
        token=EnvVar("DATABRICKS_TOKEN"),
        warehouse_id="<warehouse id>",
    ),
)
```

### Where to look

- **Asset metadata** in the Dagster UI (materialization and input events):
  - `unity_catalog/table`
  - `unity_catalog/read_path`, `unity_catalog/warehouse_reasons`, `unity_catalog/query`, `unity_catalog/debug_limit`
  - `unity_catalog/registered`, `unity_catalog/synced_metadata`, `unity_catalog/statements`, `unity_catalog/warnings`
  - `dagster/table_name`
- **Logs**: logger `dagster_delta.unity_catalog` (warnings for fallbacks and uncast columns).
- **Databricks**: Catalog Explorer (columns, comments, constraints) and the SQL warehouse query history (which
  statements ran, and when).

---

## Setup

### SET-1 Install

Install the branch into the project used for testing, for example from a local checkout:

```bash
uv add --editable "<path to repo>/libraries/dagster-delta[polars,unity-catalog]"
```

**Expected:** `from dagster_delta.unity_catalog import UnityCatalogPolarsIOManager` imports.

### SET-2 Test objects

Create these objects (names are suggestions). Most can be created by materializing assets with the IO manager
(WRITE-1) and then altering them in Databricks.

| Name | Kind | Purpose |
|---|---|---|
| `t_external` | External Delta table under `root_uri` | Direct reads, writes |
| `t_external_outside` | External Delta table outside `root_uri` | READ-3, WRITE-11 |
| `t_managed` | Managed table | READ-3, WRITE-10 |
| `v_view` | View on `t_external` | READ-3, WRITE-10 |
| `t_row_filter` | External table under `root_uri` with a row filter | READ-4 |
| `t_column_mask` | External table under `root_uri` with a column mask | READ-4 |
| `t_part_date`, `t_part_ts`, `t_part_ts_ntz` | Daily-partitioned on a `date` / `timestamp` / `timestamp_ntz` column | READ-10 |
| `t_part_static` | Static partitions on a `string` column, including a key with `'` and one with `\` | READ-11, READ-12 |
| `t_part_multi` | Multi-partitioned (e.g. date x string) | READ-11 |
| `t_types` | `varchar(n)`, `char(n)`, `decimal`, `array`, `struct`, `map`, `interval`, `variant` columns | READ-7, READ-14 |
| `t_hidden` | Table the test principal cannot see | WRITE-12 |

---

## Authentication

### AUTH-1 Personal access token

**Steps:** base configuration with `token=EnvVar(...)`. Materialize an asset and read it downstream.

**Expected:** read and write succeed; no `DATABRICKS_*` variables are required besides the one you pass.

### AUTH-2 Token generator

**Steps:** remove `token`; pass a non-cached function as `token_generator=<function>` on the IO manager. Add a
counter or log line to the function. Materialize one asset and read it downstream with
`read_mode="warehouse"`.

**Expected:** success. The function is called at the start of each load / handle operation, plus once per
SQL warehouse connection.

### AUTH-3 Token generator on long-running runs

**Steps:** run a job whose total duration exceeds the token lifetime, with many inputs or several warehouse
reads spread over the run.

**Expected:** no authentication failures: each operation and each warehouse connection starts with a fresh
token. A *single* query that runs longer than the token lifetime is not covered (see the backlog).

### AUTH-4 OAuth machine-to-machine

**Steps:** `DatabricksConfig(client_id=..., client_secret=...)` for a Databricks service principal.

**Expected:** success; `auth_type` is inferred as `oauth-m2m`.

### AUTH-5 Microsoft Entra ID service principal

**Steps:** `DatabricksConfig(azure_client_id=..., azure_client_secret=..., azure_tenant_id=...)`.

**Expected:** success; `auth_type` is inferred as `azure-client-secret`.

### AUTH-6 Managed identity / CLI login

**Steps:** where available, `auth_type="azure-msi"` (optionally with `azure_client_id` for a user-assigned
identity), `auth_type="azure-cli"` after `az login`, or `auth_type="databricks-cli"` after
`databricks auth login`.

**Expected:** success with the corresponding identity.

### AUTH-7 Ambient credentials are ignored

**Steps:** with AUTH-1 (or AUTH-2) configured, also set other credentials in the environment
(e.g. `DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET`) and/or a `~/.databrickscfg` default profile
for a different identity.

**Expected:** the configured identity is used (check the principal named in any error, or in the query
history), and no OAuth discovery errors occur.

### AUTH-8 Conflicting settings are rejected

**Steps:** pass both `token` and `token_generator`; or `auth_type="pat"` together with `token_generator`.

**Expected:** a clear error that names the conflicting settings, before any request is made.

### AUTH-9 Warehouse ID formats

**Steps:** run a warehouse read with `warehouse_id="<id>"`, then with `warehouse_id="/sql/1.0/warehouses/<id>"`.

**Expected:** both work; an unrelated path (e.g. `/foo/bar`) is rejected at configuration time.

---

## Reads

### READ-1 Direct read

**Steps:** read `t_external` with the base configuration.

**Expected:** `unity_catalog/read_path = direct`; no query in the warehouse history.

### READ-2 Warehouse read

**Steps:** read `t_external` with `read_mode="warehouse"`.

**Expected:** `read_path = warehouse`, `unity_catalog/query` shows the SQL; the same rows as READ-1.

### READ-3 Auto mode routing

**Steps:** in `auto` mode, read `t_external`, `t_external_outside`, `t_managed` and `v_view`.

**Expected:**

| Table | `read_path` | `warehouse_reasons` mentions |
|---|---|---|
| `t_external` | `direct` | – |
| `t_external_outside` | `warehouse` | location not under any configured direct-read location |
| `t_managed` | `warehouse` | table type is MANAGED |
| `v_view` | `warehouse` | table type is VIEW / not DELTA |

### READ-4 Row filters and column masks

**Steps:** read `t_row_filter` and `t_column_mask` in `auto` mode, ideally as a principal that is *not* the
owner. Repeat with `read_mode="direct"`.

**Expected:** `auto` uses the warehouse, and the results respect the filter / mask. `direct` fails with
`DirectReadNotAllowedError`. **If either table is read directly, stop and report it**: that means the catalog
response does not expose the filter / mask to this principal.

Also check with your workspace admins whether attribute-based access policies (defined on a catalog or schema
rather than on the table) are in use. Those are not visible in the table metadata the IO manager inspects;
see the backlog.

### READ-5 Direct mode refuses ineligible tables

**Steps:** `read_mode="direct"` on `t_managed` and `t_external_outside`.

**Expected:** `DirectReadNotAllowedError` listing the reasons.

### READ-6 Read-only configuration

**Steps:** an IO manager without `root_uri` (and on older Dagster versions `storage_options=LocalConfig()`)
reading `t_external`.

**Expected:** `read_path = warehouse`, reason "not under any configured direct-read location". A write with this
IO manager fails with "requires `root_uri`".

### READ-7 Dtype parity

**Steps:** read `t_types` (excluding the columns used in READ-14) and a time-partitioned table both directly and
through the warehouse; compare `df.schema`.

**Expected:** identical Polars dtypes (column order may differ for partition columns). Time zones are `UTC` on
both paths.

### READ-8 `columns`, `predicate` and `table_version`

**Steps:** on an `AssetIn`, set `metadata={"columns": [...], "predicate": "...", "table_version": <n>}`.
Run on both read paths.

**Expected:** only the selected columns; rows filtered; data as of version `n`. In the warehouse query:
`SELECT <columns> ... VERSION AS OF n WHERE <predicate>`.

> The `predicate` is passed through as written. Use backtick identifiers, single-quoted strings and plain
> comparisons so it means the same on both paths.

### READ-9 Upstream metadata defaults

**Steps:** define an upstream asset (or external asset) with `metadata={"catalog": ..., "schema": ...,
"table": ..., "columns": [...], "predicate": "..."}`; read it without input metadata, then with input
metadata overriding `columns` / `predicate`.

**Expected:** the location comes from the upstream metadata; `columns` / `predicate` from upstream unless the
input overrides them.

### READ-10 Time partitions

**Steps:** for each of `t_part_date`, `t_part_ts`, `t_part_ts_ntz`, read one partition and a partition range,
on both read paths. Use a partitions definition with a non-UTC timezone for at least one run.

**Expected:** identical rows on both paths. Warehouse filters use `DATE '...'`, `TIMESTAMP '...+00:00'` and
`TIMESTAMP_NTZ '...'`.

### READ-11 Static and multi-dimensional partitions

**Steps:** read single and multiple keys of `t_part_static`; read `t_part_multi` with a key of each dimension.

**Expected:** correct rows on both paths; warehouse filters are `= '<key>'` / `in ('<a>', '<b>')` per dimension.

### READ-12 Partition keys with quotes and backslashes

**Steps:** read the `t_part_static` partitions whose keys contain `'` and `\`, through the warehouse.

**Expected:** exactly the rows of those partitions (not zero rows, not other rows). The query contains backslash
escapes, e.g. `'o\'neil'`.

### READ-13 `string_partition_fallback`

**Steps:** find or create a partitioned table whose partition column type cannot be used for typed filters (or
whose Unity Catalog column metadata cannot be mapped). Read a partition through the warehouse, first with
the default, then with `string_partition_fallback=True`.

**Expected:** without the option: an error that names `string_partition_fallback`. With it: a warning in the
logs, and the query compares partition keys as strings.

### READ-14 Unmappable column types

**Steps:** read the `interval` / `variant` / other unusual columns of `t_types` through the warehouse.

**Expected:** the read succeeds; columns that cannot be mapped or cast are returned as the warehouse delivered
them, with one warning listing them. Note the actual Arrow types in the results log.

### READ-15 Debug limit

**Steps:** `debug_limit=10` on the IO manager; read a large table on both paths.

**Expected:** at most 10 rows; `unity_catalog/debug_limit = 10`; a warning in the logs; warehouse query ends in
`LIMIT 10`.

### READ-16 LazyFrame inputs

**Steps:** annotate an input as `pl.LazyFrame`; read on both paths.

**Expected:** a `LazyFrame` on both paths (the warehouse path loads the data first, then returns `.lazy()`).

### READ-17 Large warehouse results

**Steps:** read a table with many millions of rows through the warehouse.

**Expected:** completes (cloud fetch is enabled). Note duration and memory in the results log.

---

## Writes

### WRITE-1 New table is written and registered

**Steps:** materialize a new asset (with a description and `metadata={"primary_key": [...]}`) that does not
exist in the catalog yet.

**Expected:**

- Data is at `<root_uri>/<schema>/<table>`.
- The table appears in Catalog Explorer as an EXTERNAL table at that location, with columns, comment and primary
  key.
- `unity_catalog/registered = true`; `unity_catalog/statements` lists `CREATE TABLE IF NOT EXISTS ... LOCATION`
  and the metadata statements.
- `dagster/table_name = <catalog>.<schema>.<table>`.

### WRITE-2 Repeated write is idempotent

**Steps:** materialize the WRITE-1 asset again, unchanged.

**Expected:** `registered = false`, `synced_metadata = false`, no `statements`, and no new statements in the
warehouse query history. **If `synced_metadata` is `true` on every write**, record the table's column types: the
schema comparison is flapping.

### WRITE-3 Write modes

**Steps:** for an existing table, run each mode: `overwrite`, `append`, partition overwrite (partitioned asset),
`merge` (with a `merge_config`), `create_or_replace`, `replace_table_with_data`.

**Expected:** the same data results as with `DeltaLakePolarsIOManager`; the table stays registered and readable in
Databricks after each mode.

### WRITE-4 Schema evolution and metadata sync

**Steps:** add a column and write with `schema_mode="merge"` (or `"overwrite"`).

**Expected:** `synced_metadata = true`; `REPAIR TABLE ... SYNC METADATA` ran; Catalog Explorer shows the new
column.

### WRITE-5 `sync_metadata` modes

**Steps:** repeat an unchanged write with `sync_metadata="always"`; repeat WRITE-4 with `sync_metadata="never"`.

**Expected:** `always` runs the sync on every write; `never` does not run it even after a schema change.

### WRITE-6 Table and column comments

**Steps:** set an asset description; set `table_comment` metadata to override it; set column descriptions in
`dagster/column_schema`, including one with a `'` and one for a column that does not exist. Change a
description and write again.

**Expected:** comments appear in Catalog Explorer; the quote is preserved; a warning names the missing column;
only changed comments are re-applied. With `manage_comments=False`, no comment statements run.

### WRITE-7 Primary key

**Steps:** set `primary_key` metadata; later change it (and optionally set `primary_key_name`). Try a key column
that contains nulls.

**Expected:** the constraint appears; key columns become `NOT NULL`; a change drops and re-adds it. A column with
nulls fails with an error stating where the data was written. With `manage_primary_keys=False`, no statements.

### WRITE-8 Table remains writable after DDL

**Steps:** after WRITE-4, WRITE-6 and WRITE-7, run another write with delta-rs (any mode) and a direct read.

**Expected:** both succeed. If the write fails with an unsupported protocol / table feature error, record which
feature: the statements made Databricks upgrade the table protocol.

### WRITE-9 Existing table at its catalog location

**Steps:** register an external table at a location under the configured storage but different from
`<root_uri>/<schema>/<table>`; write to it.

**Expected:** data is written at the catalog's location; the conventional path is untouched.

### WRITE-10 Unsupported tables are rejected

**Steps:** write to `t_managed` and `v_view`.

**Expected:** `UnsupportedTableError` ("Only Unity Catalog EXTERNAL Delta tables can be written"), and nothing is
written to storage.

### WRITE-11 Locations outside the configured storage

**Steps:** write to `t_external_outside`.

**Expected:** `LocationNotCoveredError` before any data is written.

### WRITE-12 Table not visible to the principal

**Steps:** write an asset whose name matches `t_hidden` (exists, but not visible to the test principal).

**Expected:** the data is written under `root_uri`, then a `TableRegistrationError` says the table already exists
in Unity Catalog at a different location. No second table is registered, and `t_hidden` is unchanged.

### WRITE-13 Missing warehouse and `register_tables=False`

**Steps:** write a new table with no `warehouse_id`; then with a warehouse but `register_tables=False`.

**Expected:** without a warehouse, an error says the data was written and why it was not registered. With
`register_tables=False`, the write succeeds and `unity_catalog/warnings` says the table was not registered.

### WRITE-14 Missing privileges

**Steps:** remove `CREATE TABLE` on the schema (or `CREATE EXTERNAL TABLE` on the external location) from the test
principal; write a new table.

**Expected:** a `TableRegistrationError` naming the principal and listing the privileges to check, and stating where
the data was written. After granting the privilege, re-running registers the table.

### WRITE-15 Partitioned writes in parallel

**Steps:** with a multi-process executor, backfill several partitions of a partitioned asset at once, on a table
that does not have its primary key yet.

**Expected (known issue TD-1):** some steps may fail with an "already exists" error from `ADD CONSTRAINT`, even
though their data was written. Record whether it happens; re-running the failed steps succeeds.

---

## Errors and operations

### ERR-1 Not-found and permission errors

**Steps:** read a table that does not exist; read one the principal cannot see; read one the principal can see but
not `SELECT` (warehouse path).

**Expected:** "not found, or ... is not allowed to see it" naming the principal and the privileges to check; for
the last case, "is not allowed to read". No raw `ServerOperationError` without context.

### OPS-1 Metadata lookups do not use the warehouse

**Steps:** stop the SQL warehouse; run READ-1 (direct read) and WRITE-2 (unchanged write).

**Expected:** both succeed without starting the warehouse (check the warehouse state and query history).

### OPS-2 Stopped warehouse

**Steps:** with a stopped classic warehouse, run a warehouse read and a write that needs registration.

**Expected:** both wait for the warehouse to start, then succeed. Record the start-up time.

### OPS-3 Asset metadata

**Steps:** review the input and materialization metadata from the tests above.

**Expected:** it is clear for each read which path was used and why, and for each write what was registered,
synced or skipped.

---

## Migration from `dagster-unity-catalog-polars`

These tests check the steps of [MIGRATION.md](MIGRATION.md) on a real project.

### MIG-1 Drop-in configuration

**Steps:** replace

```python
DatabricksUnityCatalogInputManager(token_generator, server_hostname, endpoint)
```

with

```python
UnityCatalogPolarsIOManager(
    catalog="<default catalog>",
    databricks=DatabricksConfig(workspace_url=server_hostname, warehouse_id=endpoint),
    token_generator=token_generator,
)
```

keeping the upstream `catalog` / `schema` / `table` / `partition_expr` metadata unchanged.

**Expected:** existing assets load without code changes besides the IO manager definition.

### MIG-2 Result parity

**Steps:** for a few representative inputs (unpartitioned, partitioned, with `columns` / `predicate`), run the
parity script from [MIGRATION.md step 8](MIGRATION.md#step-8-validate-result-parity).

**Expected:** equal data. Known differences: dtypes may differ where the old manager returned the warehouse's
types (e.g. time zone names); partition keys containing `'` now match correctly.

### MIG-3 Debug input manager

**Steps:** replace `DebugDatabricksUnityCatalogInputManager(..., limit=n)` with `debug_limit=n`.

**Expected:** at most `n` rows per input.

---

## Results log

| Date | Test ID | Result | Notes (versions, warehouse type, observed types, timings, issues) |
|---|---|---|---|
| | | | |
