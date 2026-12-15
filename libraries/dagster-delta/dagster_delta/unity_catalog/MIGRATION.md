# Migrating from `dagster-unity-catalog-polars` to `UnityCatalogPolarsIOManager`

This guide moves an existing Dagster project from `dagster-unity-catalog-polars`
(`DatabricksUnityCatalogInputManager`, `DebugDatabricksUnityCatalogInputManager`, `read_uc_table`) to the
Unity Catalog IO manager in `dagster-delta`.

The recommended path has two phases:

1. **Like-for-like swap** (steps 1–9): replace the input manager with a configuration that behaves like the
   old one (all reads through the SQL warehouse, no writes). No asset code changes are needed in most
   projects.
2. **Optional follow-ups** (step 10): direct reads from storage and writes of external tables, once the swap
   is validated.

Contents:

- [Before you start](#before-you-start)
- [Step-by-step](#step-by-step)
- [Reference: parameter mapping](#reference-parameter-mapping)
- [Reference: metadata](#reference-metadata)
- [Reference: behaviour differences](#reference-behaviour-differences)
- [Troubleshooting](#troubleshooting)
- [Migration checklist](#migration-checklist)

---

## Before you start

### Requirements

| Requirement | Version |
|---|---|
| Python | >= 3.11 |
| `dagster` | >= 1.13 |
| `polars` | >= 1.37.0 |
| `deltalake` | >= 1.3.0 (installed automatically) |
| `databricks-sdk`, `databricks-sql-connector[pyarrow]` | installed by the `unity-catalog` extra |

### Access

The principal used by the project needs the same privileges as before: `USE CATALOG`, `USE SCHEMA` and `SELECT` on
the tables it reads, and `CAN USE` on the SQL warehouse. In addition, the IO manager looks up each table through the
Unity Catalog REST API before reading it; that lookup uses the same privileges and does not need the SQL warehouse.

### What you will need from the existing project

- The token generator function passed to `DatabricksUnityCatalogInputManager` today.
- The `server_hostname` and `endpoint` values passed to it today.
- The resource key(s) under which the input manager is registered (e.g. `"uc_input"`).

---

## Step-by-step

### Step 1: Inventory the current usage

Find every place the old package is used:

```bash
grep -rn "dagster_unity_catalog_polars\|DatabricksUnityCatalogInputManager\|DebugDatabricksUnityCatalogInputManager\|read_uc_table" --include=*.py .
```

Group the results:

| Usage | Handled in |
|---|---|
| `DatabricksUnityCatalogInputManager(...)` | [Step 3](#step-3-replace-the-input-manager-definition) |
| `DebugDatabricksUnityCatalogInputManager(...)` | [Step 6](#step-6-replace-the-debug-input-manager) |
| `read_uc_table(...)` called directly | [Step 7](#step-7-replace-direct-read_uc_table-calls) |
| Upstream assets whose metadata holds `catalog` / `schema` / `table` / `partition_expr` | [Step 4](#step-4-review-upstream-metadata) |

### Step 2: Update dependencies

Replace `dagster-unity-catalog-polars` with `dagster-delta` and its extras:

```bash
uv remove dagster-unity-catalog-polars
uv add "dagster-delta[polars,unity-catalog]"
```

(or the equivalent in `requirements.txt` / `pyproject.toml`).

> **Until a release with the Unity Catalog IO manager is published**, install from the repository instead, e.g.
> `uv add "dagster-delta[polars,unity-catalog] @ git+<repository URL>@<branch>#subdirectory=libraries/dagster-delta"`
> or an editable install of a local checkout.

Keep the old package installed in parallel during validation if you want to run the parity check in
[step 8](#step-8-validate-result-parity); remove it in [step 9](#step-9-remove-the-old-package).

### Step 3: Replace the input manager definition

Before:

```python
from dagster_unity_catalog_polars import DatabricksUnityCatalogInputManager

resources = {
    "uc_input": DatabricksUnityCatalogInputManager(
        token_generator,  # non-cached function returning a Databricks token
        server_hostname,  # e.g. "adb-1234567890.12.azuredatabricks.net"
        endpoint,  # e.g. "/sql/1.0/warehouses/abc123"
    ),
}
```

After:

```python
from dagster_delta.unity_catalog import DatabricksConfig, UnityCatalogPolarsIOManager

resources = {
    "uc_input": UnityCatalogPolarsIOManager(
        catalog="<default catalog>",
        databricks=DatabricksConfig(
            workspace_url=server_hostname,  # hostname with or without https://
            warehouse_id=endpoint,  # the old endpoint path is accepted as-is
        ),
        token_generator=token_generator,  # the same function
    ),
}
```

Notes:

- **Keep the resource key** (`"uc_input"` above). Assets that use `input_manager_key="uc_input"` or
  `io_manager_key="uc_input"` then need no changes.
- **`catalog`** is required. It is used only when the upstream metadata does not specify a `catalog`; set it to the
  catalog most of your inputs come from.
- **Do not set `root_uri`** in this phase. Without it, every read goes through the SQL warehouse exactly as before,
  and the IO manager cannot write.
- **`token_generator`** works as before: it must not cache, and it is called for every SQL warehouse connection and
  at the start of every input load. It is a Python attribute, not Dagster config, so it is set in code.
- **Other authentication methods** are available instead of `token_generator` (personal access token, OAuth service
  principal, Microsoft Entra ID, managed identity, CLI login); see the Authentication section of the
  `dagster-delta` README. Use one or the other, not both.
- On older Dagster 1.13 releases, also pass `storage_options=LocalConfig()` (`from dagster_delta import
  LocalConfig`). Without it, those releases report `Missing required config entry "storage_options"`.

### Step 4: Review upstream metadata

The new IO manager resolves the table the same way as the old one when the upstream asset's metadata contains
`catalog`, `schema` and `table`, which is the usual setup. Check each upstream asset (including external assets /
`AssetSpec`s / `SourceAsset`s) against this table:

| Upstream metadata | Old behaviour | New behaviour | Action |
|---|---|---|---|
| `catalog`, `schema`, `table` all set | used | used | none |
| `catalog` missing | error | IO manager `catalog` | ensure the default is right |
| `schema` missing | error | IO manager `schema` config, else the asset key prefix, else `public` | add `schema` if you relied on the error |
| `table` missing | error | `root_name` metadata, else the last part of the asset key | add `table` if the asset key differs from the table name |
| `partition_expr` | upstream or input metadata | **upstream metadata only** | move `partition_expr` from `AssetIn` metadata to the upstream asset |
| `columns`, `predicate` | upstream as default, input overrides | same | none |

The upstream `predicate` is used as a default for every input of that asset, as before.

### Step 5: Check partitioned inputs

For partitioned upstream assets, the new IO manager builds **typed** partition filters from the Unity Catalog column
type of the `partition_expr` column, where the old one always compared partition keys as strings:

| Partition column type | Partitions definition | Filter (example) |
|---|---|---|
| `date` | time window | `` `dt` >= DATE '2024-01-01' AND `dt` < DATE '2024-01-02' `` |
| `timestamp` | time window | `` `ts` >= TIMESTAMP '2024-01-01 00:00:00+00:00' AND ... `` (UTC) |
| `timestamp_ntz` | time window | `` `ts` >= TIMESTAMP_NTZ '2024-01-01 00:00:00' AND ... `` |
| `string` / integer | time window | formatted with the partitions definition's `fmt` |
| `string` / integer | static / dynamic | `` `p` = 'a' `` or `` `p` in ('a', 'b') `` |

What to check:

- **Time-window partitions on `string` / integer columns:** the partitions definition's format (`fmt`) must match how
  the column stores the value (e.g. `%Y-%m-%d` vs `%Y%m%d`). The old manager compared the partition key itself.
- **Multi-dimensional partitions** are now supported: set `partition_expr` to a mapping of dimension name to column.
- **If a typed filter cannot be built** (unusual column type, or a partition column missing from the table metadata),
  the read fails with an error mentioning `string_partition_fallback`. Setting `string_partition_fallback=True` on
  the IO manager restores the old string comparison for those cases (warehouse reads only, with a warning).
- **Partition keys containing `'`** now match correctly; the old manager's quoting silently changed them.

### Step 6: Replace the debug input manager

Before:

```python
DebugDatabricksUnityCatalogInputManager(token_generator, server_hostname, endpoint, limit=1000)
```

After: the same configuration as step 3, plus `debug_limit`:

```python
UnityCatalogPolarsIOManager(..., debug_limit=1000)
```

`debug_limit` adds `LIMIT n` to every read and records it in the input metadata (`unity_catalog/debug_limit`).
The old debug manager defaulted to 10 000 rows; `debug_limit` has no default.

### Step 7: Replace direct `read_uc_table` calls

There is **no public replacement yet** for calling `read_uc_table(query, token_generator, server_hostname, endpoint)`
directly (tracked as TD-2 in [BACKLOG.md](BACKLOG.md)). Until there is, replace it with the equivalent code using
`databricks-sql-connector` (installed by the `unity-catalog` extra):

```python
import polars as pl
from databricks import sql


def read_uc_table(query: str, token_generator, server_hostname: str, endpoint: str) -> pl.DataFrame:
    """Drop-in for dagster_unity_catalog_polars.read_uc_table."""
    with (
        sql.connect(
            server_hostname=server_hostname,
            http_path=endpoint,
            access_token=token_generator(),
            use_cloud_fetch=True,
        ) as conn,
        conn.cursor() as cursor,
    ):
        cursor.execute(query)
        return pl.DataFrame(cursor.fetchall_arrow())
```

If you build queries with partition values, escape `'` and `\` with a backslash (`'o\'neil'`), not by doubling the
quote: Databricks SQL concatenates `'o''neil'` to `oneil`.

### Step 8: Validate result parity

Compare the old and new IO managers on a few representative inputs (unpartitioned, partitioned, with `columns` /
`predicate`). The script below loads the same table with both:

```python
import polars as pl
from dagster import PythonObjectDagsterType, build_input_context, build_output_context
from dagster_unity_catalog_polars import DatabricksUnityCatalogInputManager

from dagster_delta.unity_catalog import DatabricksConfig, UnityCatalogPolarsIOManager

old = DatabricksUnityCatalogInputManager(token_generator, server_hostname, endpoint)
new = UnityCatalogPolarsIOManager(
    catalog="<default catalog>",
    databricks=DatabricksConfig(workspace_url=server_hostname, warehouse_id=endpoint),
    token_generator=token_generator,
).create_io_manager(None)

upstream_metadata = {"catalog": "<catalog>", "schema": "<schema>", "table": "<table>"}
input_metadata = {"columns": ["<col>", ...]}  # optional: "predicate", ...


def context():
    return build_input_context(
        upstream_output=build_output_context(definition_metadata=upstream_metadata),
        definition_metadata=input_metadata,
        dagster_type=PythonObjectDagsterType(pl.DataFrame),
    )


old_df = old.load_input(context())
new_df = new.load_input(context())

print("schema old:", old_df.schema)
print("schema new:", new_df.schema)
key = old_df.columns
print("equal:", old_df.sort(key).equals(new_df.select(old_df.columns).sort(key)))
```

Expected: equal data. Differences you may see, and what they mean:

- **Dtypes**: the new IO manager casts warehouse results to the types `deltalake` uses for the table (e.g. time
  zone `UTC` instead of `Etc/UTC`, `decimal` precision from the table definition). Values are the same. If
  downstream code depends on the old dtypes, cast in the asset.
- **Column order**: may differ; compare after selecting the same column order (as above).
- **Rows for partition keys containing `'`**: the new result is the correct one.

For partitioned inputs, add `asset_key=AssetKey("<asset>")`, `asset_partition_key_range=PartitionKeyRange(...)`
and `asset_partitions_def=<partitions definition>` to `build_input_context`, and `partition_expr` to
`upstream_metadata`.

Then run the project's jobs (or a representative subset) in a non-production deployment and compare outputs with a
previous run.

### Step 9: Remove the old package

Once parity is confirmed and all usages from step 1 are migrated:

```bash
uv remove dagster-unity-catalog-polars
grep -rn "dagster_unity_catalog_polars" --include=*.py .  # must return nothing
```

### Step 10 (optional): Direct reads and writes

After the swap is stable, the same IO manager can:

- **Read external tables directly from storage** (no SQL warehouse) when they are under a location covered by
  configured storage credentials: set `root_uri` and `storage_options` (and `direct_read_locations` for further
  locations). Tables with row filters or column masks, managed tables and views keep going through the warehouse.
  Set `read_mode="warehouse"` to keep all reads on the warehouse.
- **Write external Delta tables**, registering new ones in Unity Catalog and keeping comments, primary keys and
  schema in sync.

See the Unity Catalog section of the `dagster-delta` README for the configuration, and [TESTING.md](TESTING.md) for
the checks to run before enabling either.

---

## Reference: parameter mapping

| `dagster-unity-catalog-polars` | `UnityCatalogPolarsIOManager` |
|---|---|
| `token_generator` (positional) | `token_generator=` |
| `server_hostname` (positional) | `databricks=DatabricksConfig(workspace_url=...)` |
| `endpoint` (positional) | `databricks=DatabricksConfig(warehouse_id=...)` (ID or HTTP path) |
| `DebugDatabricksUnityCatalogInputManager(..., limit=n)` | `debug_limit=n` |
| – | `catalog=` (required; default catalog) |
| – | `read_mode=` (`auto` / `direct` / `warehouse`; without `root_uri` everything is read through the warehouse) |
| – | `string_partition_fallback=` (old string partition filters when typed filters are impossible) |
| `read_uc_table(...)` | no public replacement yet; see [step 7](#step-7-replace-direct-read_uc_table-calls) |

## Reference: metadata

| Key | Where | Meaning |
|---|---|---|
| `catalog` | upstream asset | Catalog; falls back to the IO manager `catalog` |
| `schema` | upstream asset | Schema; falls back to the IO manager `schema`, the asset key prefix, `public` |
| `table` (alias of `root_name`) | upstream asset | Table; falls back to the last part of the asset key |
| `partition_expr` | upstream asset | Partition column (or mapping per dimension) |
| `columns` | input, or upstream as default | Columns to read |
| `predicate` | input, or upstream as default | Extra filter, appended as `AND (<predicate>)` |
| `table_version` | input | Read a specific Delta table version (`VERSION AS OF`) |

Input metadata written by the IO manager (visible in the Dagster UI): `unity_catalog/table`,
`unity_catalog/read_path`, `unity_catalog/warehouse_reasons`, `unity_catalog/query`, `unity_catalog/debug_limit`.

## Reference: behaviour differences

| Topic | Old | New |
|---|---|---|
| Missing `catalog` / `schema` / `table` metadata | error | defaults (see step 4) |
| `partition_expr` in input metadata | used | ignored; must be on the upstream asset |
| Partition filters | string comparison | typed by column type; optional string fallback |
| Quotes in partition keys | `'o''neil'` (matched `oneil`) | `'o\'neil'` (correct) |
| Filter order | `(<predicate>) AND (<partition filter>)` | `<partition filter> AND (<predicate>)` (same result) |
| Result dtypes | as returned by the warehouse | cast to the table's Delta types; uncastable columns as returned, with a warning |
| Table lookup | none | one Unity Catalog REST call per input (no warehouse needed) |
| Outputs | not supported (`NotImplementedError`) | supported for external tables when `root_uri` is configured; otherwise a clear error |
| Debug limit | separate class, default 10 000 | `debug_limit` option, no default |
| `LazyFrame` inputs | loaded, then `.lazy()` | same on the warehouse path; lazy scan on the direct path |
| Errors | raw `ServerOperationError` | `TableNotFoundOrNotVisibleError` / `UnityCatalogPermissionError` naming the principal and privileges |

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ImportError: ... pip install 'dagster-delta[unity-catalog]'` | Extra not installed | Install `dagster-delta[polars,unity-catalog]` |
| `Missing required config entry "storage_options"` | Older Dagster 1.13 release | Pass `storage_options=LocalConfig()` |
| `A token_generator was passed together with [...]` | `token_generator` combined with `token` / other credentials | Use only one authentication method |
| `warehouse_id must be a SQL warehouse ID or '/sql/1.0/warehouses/<id>'` | Unexpected `endpoint` format | Pass the warehouse ID or its HTTP path |
| `TableNotFoundOrNotVisibleError: Table x.y.z was not found, or '<principal>' is not allowed to see it` | Wrong name (check step 4 fallbacks), or missing `USE CATALOG` / `USE SCHEMA` / `SELECT` | Fix the metadata, or grant the listed privileges |
| `UnityCatalogPermissionError: ... is not allowed to read x.y.z` | Principal lacks `SELECT` | Grant `SELECT` |
| `Asset ... has partitions, but no 'partition_expr' metadata value` | `partition_expr` only on the input | Move it to the upstream asset (step 4) |
| `PartitionFilterError: Cannot build typed partition filters ...` | Partition column type unsupported / unknown | Set `string_partition_fallback=True`, or fix the column type |
| Partitioned input returns no rows | Time-window partitions on a string column with a different format | Set `fmt` on the partitions definition to match the column (step 5) |
| Warning: `Columns [...] could not be cast to their Delta types` | Column types without a Delta equivalent | Usually harmless; the columns are returned as the warehouse delivered them |
| `Writing x.y.z requires root_uri and storage_options` | The IO manager is also used for an asset's output | Use a different IO manager for outputs, or configure writes (step 10) |
| `DirectReadNotAllowedError` | `read_mode="direct"` on a table that must be read through the warehouse | Use `read_mode="auto"` or `"warehouse"` |

---

## Migration checklist

Copy into the project's tracking issue:

- [ ] Step 1: all usages inventoried (input managers, debug managers, `read_uc_table` calls, upstream metadata)
- [ ] Step 2: dependencies updated
- [ ] Step 3: input manager definitions replaced (same resource keys)
- [ ] Step 4: upstream metadata reviewed (`catalog` / `schema` / `table` / `partition_expr`)
- [ ] Step 5: partitioned inputs checked (column types, `fmt`, fallback needed?)
- [ ] Step 6: debug input managers replaced with `debug_limit`
- [ ] Step 7: direct `read_uc_table` calls replaced
- [ ] Step 8: parity validated (script + non-production run)
- [ ] Step 9: old package removed
- [ ] Step 10 (optional): direct reads / writes evaluated with [TESTING.md](TESTING.md)
