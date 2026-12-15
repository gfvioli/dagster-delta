# dagster-delta
Dagster deltalake implementation for Pyarrow & Polars. Originally forked from dagster-deltalake with customizations.

The IO Managers support partition mapping, custom write modes, special metadata configuration for advanced use cases.

The supported write modes:

- **error**
- **append**
- **overwrite**
- **ignore**
- **merge**
- **create_or_replace**

## Merge

dagster-delta supports MERGE execution with a couple pre-defined MERGE types (dagster_delta.config.MergeType):

- **deduplicate_insert**  <- Deduplicates on write
- **update_only**  <- updates only the matches records
- **upsert**  <- updates existing matches and inserts non matched records
- **replace_and_delete_unmatched** <- updates existing matches and deletes unmatched
- **custom** <- custom Merge with MergeOperationsConfig

Example:
```python
from dagster_delta import DeltaLakePolarsIOManager, WriteMode, MergeConfig, MergeType


@asset(
    key_prefix=["my_schema"]  # will be used as the schema (parent folder) in Delta Lake
)
def my_table() -> pl.DataFrame:  # the name of the asset will be the table name
    ...


defs = Definitions(
    assets=[my_table],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="s3://bucket",
            mode=WriteMode.merge,  # or just "merge"
            merge_config=MergeConfig(
                merge_type=MergeType.upsert,
                predicate="s.a = t.a",
                source_alias="s",
                target_alias="t",
            ),
        )
    },
)
```

Custom merge (gives full control)
```python
from dagster_delta import (
    DeltaLakePolarsIOManager,
    WriteMode,
    MergeConfig,
    MergeType,
    MergeOperationsConfig,
    WhenNotMatchedInsertAll,
    WhenMatchedUpdateAll,
)


@asset(
    key_prefix=["my_schema"]  # will be used as the schema (parent folder) in Delta Lake
)
def my_table() -> pl.DataFrame:  # the name of the asset will be the table name
    ...


defs = Definitions(
    assets=[my_table],
    resources={
        "io_manager": DeltaLakePolarsIOManager(
            root_uri="s3://bucket",
            mode=WriteMode.merge,  # or just "merge"
            merge_config=MergeConfig(
                merge_type=MergeType.custom,
                predicate="s.a = t.a",
                source_alias="s",
                target_alias="t",
                merge_operations_config=MergeOperationsConfig(
                    when_not_matched_insert_all=[
                        WhenNotMatchedInsertAll(predicate="s.price > 600")
                    ],
                    when_matched_update_all=[WhenMatchedUpdateAll()],
                ),
            ),
        )
    },
)
```

## Special metadata configurations

The write options `mode`, `schema_mode`, `writer_properties`, `commit_properties`, `merge_predicate`, and `merge_operations_config` can be set in the asset definition metadata or overridden at runtime using `context.add_output_metadata(...)`. Resolution order is: runtime metadata -> definition metadata -> IO manager config.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"mode": "append"},
)
def my_asset(context: dg.AssetExecutionContext) -> pl.DataFrame:
    context.add_output_metadata({"mode": "overwrite", "schema_mode": "overwrite"})
    ...
```

### **Add** additional `table_configuration`
Specify additional table configurations for `configuration` in `write_deltalake`.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"table_configuration": {"delta.enableChangeDataFeed": "true"}},
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the write `mode`
Override the write `mode` to be used in `write_deltalake`.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"mode": "append"},
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the `commit_properties`
Override the `commit_properties` to be used in `write_deltalake` (e.g. `custom_metadata`).

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"commit_properties": {"custom_metadata": {"owner": "John Doe"}}},
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the write `schema_mode`
Override the `schema_mode` to be used in `write_deltalake`.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"schema_mode": "merge"},
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the `writer_properties`
Override the `writer_properties` to be used in `write_deltalake`.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={
        "writer_properties": {
            "compression": "SNAPPY",
        }
    },
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the `merge_predicate`
Override the `merge_predicate` to be used with `merge` execution.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"merge_predicate": "s.foo = t.foo AND s.bar = t.bar"},
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the `merge_operations_config`
Override the `merge_operations_config` to be used with `custom` `merge` execution.

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={
        "merge_operations_config": MergeOperationsConfig(
            when_not_matched_insert_all=[WhenNotMatchedInsertAll()],
            when_matched_update_all=[WhenMatchedUpdateAll()],
        ).model_dump(),
    },
)
def my_asset() -> pl.DataFrame: ...
```

### **Overwrite** the `schema`
Override the `schema` of where the table will be saved

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    metadata={"schema": "custom_db_schema"},
)
def my_asset() -> pl.DataFrame: ...
```

### **Set** the `columns` that need to be read
Override the `columns` to only load these columns in

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    ins={"upstream_asset": dg.AssetIn(metadata={"columns": ["foo", "bar"]})},
)
def my_asset(upstream_asset) -> pl.DataFrame: ...
```

### **Set** the `predicate` to filter rows on read
Set a SQL `predicate` filter when loading an input in `DeltaLakePolarsIOManager`. Works with or without partitions (combined with partition filters using `AND` when partitioned).

```python
@dg.asset(
    io_manager_key="deltalake_io_manager",
    ins={"upstream_asset": dg.AssetIn(metadata={"predicate": "flag in ('red','white','blue')"})},
)
def my_asset(upstream_asset) -> pl.DataFrame: ...
```

### **Override** table name using `root_name`

Instead of using the asset_name for the table name it's possible to set a custom table name using the `root_name` in the asset definition metadata.

This is useful where you have two or multiple assets who have the same table structure, but each asset is a subset of the full table partition_definition, and it wasn't possible to combine this into a single asset due to requiring different underlying Op logic and/or upstream assets:

```python
import polars as pl
import dagster as dg


@dg.asset(
    io_manager_key="deltalake_io_manager",
    partitions_def=dg.StaticPartitionsDefinition(["a", "b"]),
    metadata={
        "partition_expr": "foo",
        "root_name": "asset_partitioned",
    },
)
def asset_partitioned_1(upstream_1: pl.DataFrame, upstream_2: pl.DataFrame) -> pl.DataFrame: ...


@dg.asset(
    partitions_def=dg.StaticPartitionsDefinition(["c", "d"]),
    metadata={
        "partition_expr": "foo",
        "root_name": "asset_partitioned",
    },
)
def asset_partitioned_2(upstream_3: pl.DataFrame, upstream_4: pl.DataFrame) -> pl.DataFrame: ...
```

Effectively this would be the flow:

```

                 {static_partition_def: [a,b]}
┌───────────┐
│upstream 1 ├─┐ ┌────────────────────────┐
└───────────┘ │ │                        │            write to storage on partition (a,b)
┌───────────┐ └─►   asset_partitioned_1  ├──────────────────────┐
│upstream 2 ├───►                        │                      │
└───────────┘   └────────────────────────┘       ┌──────────────▼──────────────────┐
                                                 │                     partitions  │
                                                 │  asset_partitioned:             │
                                                 │                     [a,b,c,d]   │
┌───────────┐   ┌────────────────────────┐       └──────────────▲──────────────────┘
│upstream 3 ├──┐│                        │                      │
└───────────┘  └►   asset_partitioned_2  │                      │
┌───────────┐ ┌─►                        ├──────────────────────┘
│upstream 4 ├─┘ └────────────────────────┘            write to storage on partition (c,d)
└───────────┘
                 {static_partition_def: [c,d]}

```

## Unity Catalog (external tables)

`UnityCatalogPolarsIOManager` / `UnityCatalogPyarrowIOManager` read and write Databricks Unity Catalog
**external** Delta tables. Install with `pip install 'dagster-delta[polars,unity-catalog]'`.

- **Writes** go to storage with delta-rs, exactly like `DeltaLakePolarsIOManager` (all `mode`s, merges,
  schema evolution). Afterwards the table is registered in Unity Catalog (`CREATE TABLE ... LOCATION`)
  if it is new, and its metadata is synced on a SQL warehouse. Existing tables are written at the location
  Unity Catalog reports. Managed tables, views and other table types are read-only and raise an error.
- **Reads** go straight to storage with delta-rs when the table is external, has no row filter or column
  masks and lies under `root_uri` / `direct_read_locations`. Otherwise they go through the SQL warehouse,
  with the same partition, `columns`, `predicate` and `table_version` handling and the same Polars dtypes.

```python
from dagster import Definitions, EnvVar, asset
import polars as pl
from dagster_delta import AzureConfig
from dagster_delta.unity_catalog import DatabricksConfig, UnityCatalogPolarsIOManager


@asset(
    key_prefix=["sales"],  # Unity Catalog schema
    description="Orders",  # -> table comment
    metadata={"primary_key": ["order_id"]},
)
def orders() -> pl.DataFrame: ...


defs = Definitions(
    assets=[orders],
    resources={
        "io_manager": UnityCatalogPolarsIOManager(
            catalog="my_catalog",
            root_uri="abfss://lake@myaccount.dfs.core.windows.net/silver",  # new tables: root/schema/table
            storage_options=AzureConfig(account_name="myaccount", use_azure_cli=True),
            databricks=DatabricksConfig(
                workspace_url="https://adb-1234567890.12.azuredatabricks.net",
                token=EnvVar("DATABRICKS_TOKEN"),
                warehouse_id="abc123def456",
            ),
        ),
    },
)
```

For read-only use (e.g. other teams' catalogs) omit `root_uri`; all reads then go through the warehouse.
On older Dagster 1.13 releases, pass `storage_options=LocalConfig()` explicitly in that case.

### Configuration

| Field | Default | Description |
|---|---|---|
| `catalog` | required | Default catalog; override per asset with `catalog` metadata. |
| `databricks` | required | Workspace URL, authentication and `warehouse_id` (see below). |
| `read_mode` | `auto` | `auto` (direct when allowed, else warehouse), `direct` (fail if not allowed) or `warehouse`. |
| `direct_read_locations` | `[root_uri]` | Storage prefixes the configured credentials can read directly. |
| `register_tables` | `True` | Register new tables after their first write. |
| `sync_metadata` | `on_change` | When to run `REPAIR TABLE ... SYNC METADATA` after writing an existing table: `on_change` (schema differs), `always` or `never`. |
| `manage_comments` | `True` | Table comment from the asset description (or `table_comment` metadata); column comments from `dagster/column_schema` descriptions. |
| `manage_primary_keys` | `True` | Primary key from `primary_key` (and optional `primary_key_name`) metadata. Sets `NOT NULL` on the key columns. |
| `debug_limit` | `None` | Debugging: read at most this many rows (`LIMIT n` on both read paths). |
| `string_partition_fallback` | `False` | Warehouse reads: if typed partition filters cannot be built from the column types, compare partition keys as strings instead of failing. |
| `token_generator` | `None` | Non-cached callable returning a Databricks token (see below). |

All other `DeltaLakePolarsIOManager` options (`mode`, `merge_config`, `schema_mode`, `writer_properties`, ...)
and metadata overrides work as described above. `table` metadata is accepted as an alias of `root_name`, and the
upstream asset's `columns` / `predicate` metadata are used as defaults for inputs.
Metadata statements only run when something changed, so repeated materializations do not use the warehouse.

`databricks.warehouse_id` accepts either the warehouse ID (`abc123`) or its HTTP path (`/sql/1.0/warehouses/abc123`).

The Unity Catalog metadata lookup done for every read and write is a REST call; it never needs a running SQL
warehouse. The warehouse is only used for warehouse reads and for statements after a write (registering a new
table, syncing metadata after a schema change, comment / primary key changes).

Warehouse results are cast to the types delta-rs would return. Columns whose Unity Catalog type cannot be mapped
or whose values cannot be cast are returned as the warehouse delivered them, and a warning is logged.

### Authentication

`DatabricksConfig` uses the same credentials for Unity Catalog REST calls and the SQL warehouse. `auth_type`
is inferred from the fields you set, or set it explicitly:

| `auth_type` | Fields |
|---|---|
| `pat` | `token` |
| `oauth-m2m` | `client_id`, `client_secret` (Databricks service principal) |
| `azure-client-secret` | `azure_client_id`, `azure_client_secret`, `azure_tenant_id` |
| `azure-msi` | optional `azure_client_id` for a user-assigned identity |
| `azure-cli`, `databricks-cli` | none (uses the logged-in CLI identity) |
| `env-oidc`, `file-oidc`, `github-oidc`, `azure-devops-oidc` | workload identity federation via the usual `DATABRICKS_*` env vars |
| `default` | `databricks-sdk` unified auth (env vars, `profile` in `~/.databrickscfg`) |
| `token-generator` | a `token_generator` callable on the IO manager (see below) |

For `pat`, `oauth-m2m`, `azure-client-secret` and `token-generator` only the configured values are used;
ambient `DATABRICKS_*` environment variables and `~/.databrickscfg` are ignored.

#### Token generator

If you already have a function that returns a Databricks access token (e.g. an Entra ID token from your own
identity setup), pass it as `token_generator` instead of credentials in `databricks`. This is the same pattern as
`dagster-unity-catalog-polars`: the function should **not** cache, it is called for every SQL warehouse connection
(`access_token=token_generator()`) and at the start of every load / handle operation for Unity Catalog REST calls,
so every query starts with a fresh token.

```python
def get_databricks_token() -> str:
    # e.g. with azure-identity:
    # return credential.get_token("2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default").token
    ...


UnityCatalogPolarsIOManager(
    catalog="my_catalog",
    databricks=DatabricksConfig(
        workspace_url="https://adb-123.azuredatabricks.net", warehouse_id="abc123"
    ),
    token_generator=get_databricks_token,
)
```

`token_generator` is a Python-level resource attribute (not Dagster config), so it is set in code, not in the
launchpad.

### Errors

Unity Catalog reports tables the principal may not see as "not found". Errors therefore name the
authenticated principal and the privileges to check (`USE CATALOG`, `USE SCHEMA`, `SELECT`, and for
registration `CREATE TABLE` and `CREATE EXTERNAL TABLE`). If registration fails after a write, the error
says where the data was written, so the run can simply be retried.

### Migrating from `dagster-unity-catalog-polars`

```python
# before
DatabricksUnityCatalogInputManager(token_generator, server_hostname, endpoint)
DebugDatabricksUnityCatalogInputManager(token_generator, server_hostname, endpoint, limit=1000)

# after
UnityCatalogPolarsIOManager(
    catalog="my_catalog",  # used when the upstream metadata has no `catalog`
    databricks=DatabricksConfig(workspace_url=server_hostname, warehouse_id=endpoint),
    token_generator=token_generator,
    # debug_limit=1000,
)
```

Upstream `catalog` / `schema` / `table` / `partition_expr` / `columns` / `predicate` metadata keep working.
Differences:

- Reads of external tables under `root_uri` go directly to storage (set `read_mode="warehouse"` to keep using the
  warehouse); without `root_uri` all reads use the warehouse, as before.
- Missing `catalog` / `schema` metadata fall back to the IO manager `catalog` and the `schema` config / asset key
  prefix instead of raising.
- Partition filters are typed by the column type (`DATE '...'`, `TIMESTAMP '...'`, integers); set
  `string_partition_fallback=True` to fall back to the old string comparison when that is not possible.
- Quotes in string literals are escaped with a backslash (`'o\'neil'`) instead of doubled (`'o''neil'`).
- The partition filter comes first and the `predicate` second: `<partition filter> AND (<predicate>)`.
- Outputs are supported (external tables) when `root_uri` / `storage_options` are configured.
