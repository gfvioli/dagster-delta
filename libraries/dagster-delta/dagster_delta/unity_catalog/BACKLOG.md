# Unity Catalog IO manager: backlog

Technical debt and ideas for `dagster_delta.unity_catalog` that are out of scope for the initial
implementation. Entries are not ordered by priority unless stated.

## Technical debt

### TD-1 Parallel writes can fail the post-write metadata step

**Problem:** with a multi-process executor, each partition of a backfill runs in its own step. On a table
whose metadata differs from the asset definition (typically: primary key not set yet), every step computes
the same difference and runs the same statements at the same time. Comments and `SYNC METADATA` can be
repeated safely, but `ADD CONSTRAINT ... PRIMARY KEY` fails with "already exists" in all but the first step.
Because any failed statement raises `TableRegistrationError`, those steps fail although their data was
written.

**Proposed fix:** when a post-write statement fails, re-read the table and raise only if the desired state is
still not reached. Optionally retry once.

**Workaround:** re-run the failed steps, or set the primary key once (single run) before a parallel backfill.

**Test:** TESTING.md WRITE-15.

### TD-2 No public replacement for direct `read_uc_table` calls

**Problem:** `dagster-unity-catalog-polars` exports `read_uc_table(query, token_generator, server_hostname,
endpoint)`, which code can use to run ad-hoc warehouse queries outside the IO manager. The new package's
warehouse client (`SqlWarehouse`) is not part of the public API, so such code has nothing to migrate to.

**Proposed fix:** export a small helper, e.g.
`read_uc_query(query, databricks: DatabricksConfig, token_generator=None) -> pl.DataFrame`, using the same
connection and token handling as the IO manager, and document it in the migration section.

## Future work

### Features

- **Unity Catalog tags.** Apply table tags (e.g. from asset tags or a `uc_tags` metadata key). Comparing with
  existing tags costs a warehouse query per write, so this needs a design that avoids that.
- **Managed tables.** Writes to managed tables need generated DDL for creation and schema changes
  (`CREATE TABLE` with columns from the Arrow schema, `ALTER TABLE ... ADD COLUMNS`) because metadata changes
  cannot be committed through the catalog by delta-rs.
- **Credential-vended reads and writes (`uc://`).** Where the metastore allows external data access, delta-rs
  can read and write tables through `uc://catalog.schema.table` with credentials issued by Unity Catalog, and
  tables could be registered through the REST API instead of a SQL warehouse. Would remove the need for
  storage credentials and, for reads, the warehouse.
- **Per-asset `read_mode`.** Allow overriding `read_mode` (and `debug_limit`) through input metadata.
- **Lazy / streaming warehouse reads.** The warehouse path loads the full result before returning; a streaming
  or batched variant would reduce memory use for large results.
- **Multi-dimensional time-window partitions in `string_partition_fallback`.** Currently only supported for
  single-dimension partitioning.
- **Token refresh within a single query.** With `token_generator`, a token is fetched per operation and per
  warehouse connection. A single query that runs longer than the token lifetime is not covered; refreshing per
  request (with caching based on token expiry) would cover it.

### Safety and correctness

- **Attribute-based access policies.** Row filters and column masks defined through catalog- or schema-level
  policies are not visible in the table metadata the IO manager inspects, so `auto` mode cannot route such
  tables to the warehouse. Investigate the effective-policy APIs and route affected tables to the warehouse.
- **Protocol check after DDL.** After running statements on a table, verify that its Delta protocol / table
  features are still writable by delta-rs and warn early instead of failing on the next write.
- **Cache table lookups per run.** Each read and write looks up the table in Unity Catalog; caching per run
  would reduce latency for assets read many times.

### Release and migration

- **Version bump** to the next minor version with release notes (new `unity-catalog` extra, new IO managers,
  `TableConnection.limit` / `predicate`, Databricks predicate dialect).
- **Deprecate `dagster-unity-catalog-polars`** once the new IO manager has been validated: emit a
  `DeprecationWarning` pointing to the migration section, then stop releasing it.
