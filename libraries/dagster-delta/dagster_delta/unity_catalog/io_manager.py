"""Unity Catalog IO managers: Delta Lake writes on external storage + Unity Catalog registration."""

# No `from __future__ import annotations` here: Dagster inspects the IO manager field annotations
# at runtime and does not recognize string-ified `ResourceDependency` fields.

import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional, Union, cast

from dagster import InputContext, MetadataValue, OutputContext, ResourceDependency
from dagster._core.storage.db_io_manager import DbClient, DbTypeHandler, TableSlice
from deltalake import DeltaTable
from pydantic import Field

from dagster_delta._db_io_manager import CustomDbIOManager
from dagster_delta.config import AzureConfig, GcsConfig, LocalConfig, S3Config
from dagster_delta.io_manager.arrow import _DeltaLakePyArrowTypeHandler
from dagster_delta.io_manager.base import BaseDeltaLakeIOManager, TableConnection
from dagster_delta.unity_catalog._read import build_warehouse_query, read_via_warehouse
from dagster_delta.unity_catalog._sync import (
    SyncMetadataMode,
    SyncOptions,
    metadata_spec_from_definition,
    post_write_sync,
)
from dagster_delta.unity_catalog.client import UnityCatalogClient
from dagster_delta.unity_catalog.config import DatabricksConfig
from dagster_delta.unity_catalog.errors import UnityCatalogError, not_found_or_not_visible
from dagster_delta.unity_catalog.sql import select_statement
from dagster_delta.unity_catalog.table import (
    ReadMode,
    ReadPath,
    UcTable,
    UcTableName,
    default_table_location,
    resolve_read_path,
    resolve_write_location,
)
from dagster_delta.unity_catalog.warehouse import SqlWarehouse

if TYPE_CHECKING:
    import pyarrow as pa

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UnityCatalogTableConnection(TableConnection):
    """`TableConnection` for a Unity Catalog table.

    `table_uri` is the storage location used by delta-rs for writes and direct reads.
    """

    name: UcTableName = field(default=UcTableName("_", "_", "_"))
    uc_table: UcTable | None = None
    read_path: ReadPath | None = None
    read_reasons: tuple[str, ...] = ()
    warehouse_query: str | None = None
    db_client: "UnityCatalogDbClient | None" = None

    def read_via_warehouse(self) -> "pa.Table":
        """Run the prepared warehouse query (warehouse read path only)."""
        if self.db_client is None or self.uc_table is None or self.warehouse_query is None:
            raise UnityCatalogError("Connection is not set up for a warehouse read.")
        return read_via_warehouse(
            self.db_client.warehouse,
            self.warehouse_query,
            self.uc_table,
            self.db_client.client.principal,
        )


@dataclass
class _Settings:
    databricks: DatabricksConfig
    token_generator: Callable[[], str] | None
    root_uri: str | None
    storage_options: dict[str, str]
    azure_account_name: str | None
    table_config: dict[str, str] | None
    read_mode: ReadMode
    direct_read_locations: list[str]
    sync: SyncOptions
    debug_limit: int | None = None
    string_partition_fallback: bool = False


class UnityCatalogDbClient(DbClient):
    """Resolves Unity Catalog tables to storage locations and syncs them after writes."""

    def __init__(self, settings: _Settings):
        self._settings = settings
        self._client: UnityCatalogClient | None = None
        self._warehouse: SqlWarehouse | None = None

    # -- lazily created clients ------------------------------------------------------------

    @property
    def client(self) -> UnityCatalogClient:  # noqa: D102
        if self._client is None:
            self._client = UnityCatalogClient.from_config(
                self._settings.databricks,
                self._settings.token_generator,
            )
        return self._client

    @property
    def warehouse(self) -> SqlWarehouse:  # noqa: D102
        if self._warehouse is None:
            self._warehouse = SqlWarehouse(
                self._settings.databricks,
                self.client.workspace_client.config,
                self._settings.token_generator,
            )
        return self._warehouse

    # -- DbClient interface ----------------------------------------------------------------

    @staticmethod
    def delete_table_slice(  # noqa: D102
        context: OutputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> None:
        # delta-rs overwrites partitions with a predicate; nothing to delete up front.
        pass

    @staticmethod
    def ensure_schema_exists(  # noqa: D102
        context: OutputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> None:
        # Unity Catalog schemas are not created implicitly.
        pass

    @staticmethod
    def get_select_statement(table_slice: TableSlice) -> str:  # noqa: D102
        name = _table_name(table_slice)
        return select_statement(name, table_slice.columns)

    @contextmanager
    def connect(  # type: ignore[override]
        self,
        context: OutputContext | InputContext,
        table_slice: TableSlice,
    ) -> Iterator[UnityCatalogTableConnection]:
        """Resolve the table, yield a connection, and (for outputs) sync Unity Catalog."""
        name = _table_name(table_slice)
        # Like dagster-unity-catalog-polars: a fresh token from the generator for every operation.
        self.client.refresh_token()
        if isinstance(context, InputContext):
            yield self._connect_input(context, table_slice, name)
            return

        existing, conn = self._connect_output(name)
        yield conn
        self.client.refresh_token()  # the write itself may have taken long
        self._after_write(context, conn, existing)

    # -- reads -----------------------------------------------------------------------------

    def _connect_input(
        self,
        context: InputContext,
        table_slice: TableSlice,
        name: UcTableName,
    ) -> UnityCatalogTableConnection:
        s = self._settings
        table = self.client.get_table(name)
        if table is None:
            raise not_found_or_not_visible(
                name.full_name,
                name.catalog,
                name.schema,
                self.client.principal(),
            )

        read_path, reasons = resolve_read_path(
            table,
            s.read_mode,
            s.direct_read_locations,
            s.azure_account_name,
        )

        query = None
        if read_path == ReadPath.warehouse:
            query = build_warehouse_query(
                context,
                table_slice,
                table,
                limit=s.debug_limit,
                string_partition_fallback=s.string_partition_fallback,
                default_predicate=_upstream_predicate(context),
            )

        metadata: dict[str, Any] = {
            "unity_catalog/table": MetadataValue.text(name.full_name),
            "unity_catalog/read_path": MetadataValue.text(read_path.value),
        }
        if reasons:
            metadata["unity_catalog/warehouse_reasons"] = MetadataValue.json(list(reasons))
        if query:
            metadata["unity_catalog/query"] = MetadataValue.md(f"```sql\n{query}\n```")
        if s.debug_limit is not None:
            metadata["unity_catalog/debug_limit"] = MetadataValue.int(s.debug_limit)
            logger.warning("debug_limit is set: reading at most %d rows of %s", s.debug_limit, name)
        _add_input_metadata(context, metadata)
        logger.info(
            "Reading %s via %s%s",
            name,
            read_path.value,
            f" ({'; '.join(reasons)})" if reasons else "",
        )

        return UnityCatalogTableConnection(
            table_uri=table.storage_location or "",
            storage_options=s.storage_options,
            table_config=s.table_config,
            limit=s.debug_limit,
            predicate=_upstream_predicate(context),
            name=name,
            uc_table=table,
            read_path=read_path,
            read_reasons=tuple(reasons),
            warehouse_query=query,
            db_client=self,
        )

    # -- writes ----------------------------------------------------------------------------

    def _connect_output(
        self,
        name: UcTableName,
    ) -> tuple[UcTable | None, UnityCatalogTableConnection]:
        s = self._settings
        if s.root_uri is None:
            raise UnityCatalogError(
                f"Writing {name} requires `root_uri` and `storage_options` to be configured.",
            )
        existing = self.client.get_table(name)
        location = resolve_write_location(
            existing,
            default_table_location(s.root_uri, name.schema, name.table),
            [s.root_uri, *s.direct_read_locations],
            s.azure_account_name,
        )
        logger.info(
            "Writing %s to %s (%s)",
            name,
            location,
            "existing table" if existing else "new table",
        )
        return existing, UnityCatalogTableConnection(
            table_uri=location,
            storage_options=s.storage_options,
            table_config=s.table_config,
            name=name,
            uc_table=existing,
            db_client=self,
        )

    def _after_write(
        self,
        context: OutputContext,
        conn: UnityCatalogTableConnection,
        existing: UcTable | None,
    ) -> None:
        s = self._settings
        written_schema = DeltaTable(conn.table_uri, storage_options=conn.storage_options).schema()
        spec = metadata_spec_from_definition(
            context.definition_metadata or {},
            _asset_description(context),
        )
        result = post_write_sync(
            client=self.client,
            warehouse=self.warehouse,
            name=conn.name,
            existing=existing,
            location=conn.table_uri,
            written_schema=written_schema,
            spec=spec,
            options=s.sync,
            azure_account_name=s.azure_account_name,
        )
        metadata: dict[str, Any] = {
            "unity_catalog/table": MetadataValue.text(conn.name.full_name),
            "unity_catalog/registered": MetadataValue.bool(result.registered),
            "unity_catalog/synced_metadata": MetadataValue.bool(result.synced_metadata),
        }
        if result.statements:
            metadata["unity_catalog/statements"] = MetadataValue.json(result.statements)
        if result.skipped:
            metadata["unity_catalog/warnings"] = MetadataValue.json(result.skipped)
        context.add_output_metadata(metadata)


def _table_name(table_slice: TableSlice) -> UcTableName:
    if not table_slice.database:
        raise UnityCatalogError(
            "No Unity Catalog catalog configured; set `catalog` on the IO manager or as metadata.",
        )
    return UcTableName(table_slice.database, table_slice.schema, table_slice.table)


def _upstream_predicate(context: InputContext) -> str | None:
    upstream = context.upstream_output
    metadata = (upstream.definition_metadata if upstream is not None else None) or {}
    predicate = metadata.get("predicate")
    return str(getattr(predicate, "value", predicate)) if predicate is not None else None


def _add_input_metadata(context: InputContext, metadata: dict[str, Any]) -> None:
    try:
        context.add_input_metadata(metadata)
    except Exception:  # only supported for asset inputs
        logger.debug("Could not attach input metadata", exc_info=True)


def _asset_description(context: OutputContext) -> str | None:
    try:
        if context.has_asset_key:
            return context.asset_spec.description
    except Exception:
        logger.debug("Could not determine asset description", exc_info=True)
    return None


class UnityCatalogDbIOManager(CustomDbIOManager):
    """`CustomDbIOManager` that resolves the Unity Catalog catalog per asset.

    Catalog precedence: ``catalog`` definition metadata, then the IO manager ``catalog``.
    ``table`` metadata is accepted as an alias of ``root_name``, and ``columns`` / ``predicate``
    metadata of the upstream asset are used as defaults for inputs (compatibility with
    ``dagster-unity-catalog-polars``).
    """

    def _get_table_slice(
        self,
        context: OutputContext | InputContext,
        output_context: OutputContext,
    ) -> TableSlice:
        metadata = output_context.definition_metadata or {}
        if not context.has_asset_key and metadata.get("table") and not metadata.get("root_name"):
            # Location fully given by metadata (dagster-unity-catalog-polars style): the op /
            # output name is not needed.
            table_slice = TableSlice(
                table=cast(str, metadata["table"]),
                schema=cast(str, metadata.get("schema") or self._schema or "public"),
                database=self._database,
                partition_dimensions=[],
                columns=(context.definition_metadata or {}).get("columns"),
            )
        else:
            table_slice = super()._get_table_slice(context, output_context)
        updates: dict[str, Any] = {}
        if metadata.get("catalog"):
            updates["database"] = cast(str, metadata["catalog"])
        if metadata.get("table") and not metadata.get("root_name"):
            updates["table"] = cast(str, metadata["table"])
        if (
            isinstance(context, InputContext)
            and table_slice.columns is None
            and metadata.get("columns") is not None
        ):
            # dagster-unity-catalog-polars: upstream metadata provides defaults for inputs.
            updates["columns"] = metadata["columns"]
        return table_slice._replace(**updates) if updates else table_slice


class _UnityCatalogArrowTypeHandler(_DeltaLakePyArrowTypeHandler):
    def load_input(  # type: ignore[override]
        self,
        context: InputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> Any:  # noqa: ANN401
        if (
            isinstance(connection, UnityCatalogTableConnection)
            and connection.read_path == ReadPath.warehouse
        ):
            return self.from_arrow(
                connection.read_via_warehouse(),
                context.dagster_type.typing_type,
            )
        return super().load_input(context, table_slice, connection)


class BaseUnityCatalogIOManager(BaseDeltaLakeIOManager):
    """Reads and writes Unity Catalog **external** Delta tables.

    - Writes go to storage with delta-rs (all `mode`s, merges and schema evolution), followed by
      registration (`CREATE TABLE ... LOCATION`) of new tables and metadata sync on a SQL
      warehouse. Managed tables, views and other table types cannot be written.
    - Reads go straight to storage with delta-rs when the table is external, has no row filter
      or column masks and lies under a configured location; otherwise through the SQL warehouse
      (see `read_mode`).

    The table is ``catalog.schema.table``: the catalog comes from ``catalog`` metadata or this
    config, the schema and table follow the same rules as `DeltaLakeIOManager`.
    """

    root_uri: str | None = Field(  # type: ignore[assignment]
        default=None,
        description=(
            "Storage root under which new tables are created (root_uri/schema/table). "
            "Required for writes; optional for read-only use."
        ),
    )
    storage_options: Union[AzureConfig, S3Config, LocalConfig, GcsConfig] = Field(  # noqa: UP007
        default_factory=LocalConfig,
        discriminator="provider",
        description=(
            "Credentials for the storage holding the external tables. Only used for locations "
            "under `root_uri` / `direct_read_locations`; may be omitted for read-only use, in "
            "which case all reads go through the SQL warehouse."
        ),
    )
    catalog: str = Field(description="Default Unity Catalog catalog.")
    databricks: DatabricksConfig = Field(description="Databricks workspace and authentication.")
    token_generator: ResourceDependency[Optional[Callable[[], str]]] = None  # noqa: UP045 # pyright: ignore[reportAssignmentType]
    """Optional non-cached callable returning a Databricks access token (e.g. an Entra ID token).

    Used instead of the credentials in `databricks`, the same way as in
    dagster-unity-catalog-polars: it is called for every SQL warehouse connection and at the start
    of every load / handle operation for Unity Catalog REST calls.
    """
    read_mode: ReadMode = Field(
        default=ReadMode.auto,
        description="'auto' (direct when possible, else warehouse), 'direct' or 'warehouse'.",
    )
    direct_read_locations: list[str] | None = Field(
        default=None,
        description=(
            "Storage prefixes the configured credentials can read directly. Defaults to [root_uri]."
        ),
    )
    register_tables: bool = Field(
        default=True,
        description="Register new tables in Unity Catalog after the first write.",
    )
    sync_metadata: SyncMetadataMode = Field(
        default=SyncMetadataMode.on_change,
        description="When to run REPAIR TABLE ... SYNC METADATA after writing an existing table.",
    )
    manage_comments: bool = Field(
        default=True,
        description=(
            "Set the table comment (asset description or `table_comment` metadata) and column "
            "comments (`dagster/column_schema` descriptions)."
        ),
    )
    manage_primary_keys: bool = Field(
        default=True,
        description="Set the primary key from `primary_key` metadata (informational constraint).",
    )
    debug_limit: int | None = Field(
        default=None,
        description=(
            "Debugging: read at most this many rows (adds `LIMIT n` on both read paths), like "
            "dagster-unity-catalog-polars' DebugDatabricksUnityCatalogInputManager."
        ),
    )
    string_partition_fallback: bool = Field(
        default=False,
        description=(
            "Warehouse reads only: if typed partition filters cannot be built from the column "
            "types, compare partition keys as strings (dagster-unity-catalog-polars behaviour) "
            "instead of failing."
        ),
    )

    @staticmethod
    def type_handlers() -> Sequence[DbTypeHandler]:  # noqa: D102
        return [_UnityCatalogArrowTypeHandler()]

    def _settings(self) -> _Settings:
        client_options = self.client_options.str_dict() if self.client_options is not None else {}
        storage_options = {**self.storage_options.str_dict(), **client_options}
        azure_account_name = (
            self.storage_options.account_name
            if isinstance(self.storage_options, AzureConfig)
            else None
        )
        locations = list(self.direct_read_locations or [])
        if not locations and self.root_uri:
            locations = [self.root_uri]
        return _Settings(
            databricks=self.databricks,
            token_generator=self.token_generator,
            root_uri=self.root_uri,
            storage_options=storage_options,
            azure_account_name=azure_account_name,
            table_config=self.table_config,
            read_mode=ReadMode(self.read_mode),
            direct_read_locations=locations,
            sync=SyncOptions(
                register_tables=self.register_tables,
                sync_metadata=SyncMetadataMode(self.sync_metadata),
                manage_comments=self.manage_comments,
                manage_primary_keys=self.manage_primary_keys,
            ),
            debug_limit=self.debug_limit,
            string_partition_fallback=self.string_partition_fallback,
        )

    def create_io_manager(self, context) -> CustomDbIOManager:  # noqa: D102, ANN001, ARG002
        return UnityCatalogDbIOManager(
            db_client=UnityCatalogDbClient(self._settings()),
            database=self.catalog,
            schema=self.schema_,
            type_handlers=self.type_handlers(),
            default_load_type=self.default_load_type(),
            io_manager_name="UnityCatalogIOManager",
        )


class UnityCatalogPyarrowIOManager(BaseUnityCatalogIOManager):
    """Unity Catalog IO manager for pyarrow / arro3 tables."""

    @staticmethod
    def default_load_type() -> type | None:  # noqa: D102
        import pyarrow as pa

        return pa.Table
