from __future__ import annotations

import os
from datetime import UTC, datetime

import polars as pl
import pyarrow as pa
import pytest
from dagster import (
    AssetIn,
    DailyPartitionsDefinition,
    StaticPartitionsDefinition,
    TableColumn,
    TableSchema,
    asset,
    materialize,
    mem_io_manager,
)
from deltalake import DeltaTable

from dagster_delta import LocalConfig
from dagster_delta.unity_catalog import (
    BaseUnityCatalogIOManager,
    DatabricksConfig,
    DirectReadNotAllowedError,
    LocationNotCoveredError,
    TableNotFoundOrNotVisibleError,
    TableRegistrationError,
    UcColumn,
    UcTable,
    UcTableName,
    UnityCatalogPermissionError,
    UnityCatalogPyarrowIOManager,
    UnsupportedTableError,
)
from dagster_delta.unity_catalog.polars import UnityCatalogPolarsIOManager

from .conftest import FakeUnityCatalog, FakeWarehouse

CATALOG = "main"


def _io_manager(
    root: str | None,
    cls: type[BaseUnityCatalogIOManager] = UnityCatalogPolarsIOManager,
    warehouse_id: str | None = "wh",
    **kwargs,
) -> BaseUnityCatalogIOManager:
    databricks = DatabricksConfig(
        workspace_url="https://adb-1.dagster-delta.invalid",
        token="dapi-test",
        warehouse_id=warehouse_id,
    )
    if root is not None:
        kwargs.setdefault("root_uri", root)
    # Passed explicitly: Dagster < ~1.13.x ignores defaults of discriminated-union config fields.
    kwargs.setdefault("storage_options", LocalConfig())
    return cls(catalog=CATALOG, databricks=databricks, **kwargs)


def _union_defaults_supported() -> bool:
    try:
        UnityCatalogPolarsIOManager(
            catalog=CATALOG,
            databricks=DatabricksConfig(workspace_url="https://x.invalid", token="t"),
        )
    except Exception:
        return False
    return True


def _df() -> pl.DataFrame:
    return pl.DataFrame({"id": [1, 2, 3], "region": ["EU", "US", "EU"], "value": [1.0, 2.0, 3.0]})


@asset(key_prefix=["sales"], metadata={"primary_key": ["id"]}, description="Orders table")
def orders() -> pl.DataFrame:
    return _df()


@asset(key_prefix=["sales"], ins={"orders": AssetIn(key=["sales", "orders"])}, io_manager_key="mem")
def orders_count(orders: pl.DataFrame) -> pl.DataFrame:
    return pl.DataFrame({"n": [orders.height]})


def _materialize(assets, io_manager, selection=None):  # noqa: ANN202
    return materialize(
        assets, resources={"io_manager": io_manager, "mem": mem_io_manager}, selection=selection
    )


def _output_metadata(result, step: str) -> dict:
    [event] = [e for e in result.get_step_success_events() if e.step_key == step] or [None]
    assert event is not None
    materialization = result.asset_materializations_for_node(step)[0]
    return {k: v.value for k, v in materialization.metadata.items()}


def test_new_table_is_written_registered_and_metadata_synced(
    tmp_path,
    fake_uc: tuple[FakeUnityCatalog, FakeWarehouse],
):
    catalog, warehouse = fake_uc
    result = _materialize([orders], _io_manager(str(tmp_path)))
    assert result.success

    location = f"{tmp_path}/sales/orders"
    assert DeltaTable(location).version() == 0

    table = catalog.tables["main.sales.orders"]
    assert table.storage_location == location
    assert table.comment == "Orders table"
    assert table.primary_key == ("id",)
    assert [c.nullable for c in table.columns if c.name == "id"] == [False]

    assert warehouse.statements == [
        f"CREATE TABLE IF NOT EXISTS `main`.`sales`.`orders` USING DELTA LOCATION 'file://{location}'",
        "COMMENT ON TABLE `main`.`sales`.`orders` IS 'Orders table'",
        "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `id` SET NOT NULL",
        "ALTER TABLE `main`.`sales`.`orders` ADD CONSTRAINT `orders_pk` PRIMARY KEY (`id`)",
    ]

    metadata = _output_metadata(result, "sales__orders")
    assert metadata["dagster/table_name"] == "main.sales.orders"
    assert metadata["unity_catalog/registered"] is True
    assert metadata["unity_catalog/statements"] == warehouse.statements


def test_second_write_is_idempotent(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    io_manager = _io_manager(str(tmp_path))
    assert _materialize([orders], io_manager).success
    warehouse.statements.clear()

    result = _materialize([orders], io_manager)
    assert result.success
    assert warehouse.statements == []  # nothing changed: no register, sync, comment or pk
    assert DeltaTable(f"{tmp_path}/sales/orders").version() == 1
    metadata = _output_metadata(result, "sales__orders")
    assert metadata["unity_catalog/registered"] is False
    assert metadata["unity_catalog/synced_metadata"] is False


def test_schema_change_triggers_sync_metadata(tmp_path, fake_uc):
    catalog, warehouse = fake_uc

    @asset(name="orders", key_prefix=["sales"], metadata={"schema_mode": "overwrite"})
    def orders_v2() -> pl.DataFrame:
        return _df().with_columns(pl.lit("x").alias("extra"))

    io_manager = _io_manager(str(tmp_path))
    assert _materialize([orders], io_manager).success
    warehouse.statements.clear()

    assert _materialize([orders_v2], io_manager).success
    assert "REPAIR TABLE `main`.`sales`.`orders` SYNC METADATA" in warehouse.statements
    assert [c.name for c in catalog.tables["main.sales.orders"].columns][-1] == "extra"


def test_sync_metadata_always_and_never(tmp_path, fake_uc):
    _, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success

    warehouse.statements.clear()
    assert _materialize([orders], _io_manager(str(tmp_path), sync_metadata="always")).success
    assert warehouse.statements == ["REPAIR TABLE `main`.`sales`.`orders` SYNC METADATA"]

    @asset(name="orders", key_prefix=["sales"], metadata={"schema_mode": "overwrite"})
    def orders_v2() -> pl.DataFrame:
        return _df().with_columns(pl.lit("x").alias("extra"))

    warehouse.statements.clear()
    assert _materialize([orders_v2], _io_manager(str(tmp_path), sync_metadata="never")).success
    assert warehouse.statements == []


def test_existing_table_is_written_at_its_uc_location(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    elsewhere = tmp_path / "legacy" / "orders_v1"
    _materialize([orders], _io_manager(str(tmp_path)))  # creates sales/orders
    catalog.add_table(
        UcTable(
            name=UcTableName("main", "sales", "orders"),
            table_type="EXTERNAL",
            data_source_format="DELTA",
            storage_location=str(elsewhere),
            columns=catalog.tables["main.sales.orders"].columns,
            comment="Orders table",
            primary_key=("id",),
        ),
    )
    warehouse.statements.clear()
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    assert DeltaTable(str(elsewhere)).version() == 0
    assert DeltaTable(f"{tmp_path}/sales/orders").version() == 0  # untouched


def test_managed_table_cannot_be_written(tmp_path, fake_uc):
    catalog, _ = fake_uc
    catalog.add_table(
        UcTable(
            name=UcTableName("main", "sales", "orders"),
            table_type="MANAGED",
            data_source_format="DELTA",
            storage_location="abfss://managed@uc.dfs.core.windows.net/__unitystorage/t",
        ),
    )
    with pytest.raises(UnsupportedTableError, match="Only Unity Catalog EXTERNAL Delta tables"):
        _materialize([orders], _io_manager(str(tmp_path)))
    assert not os.path.exists(f"{tmp_path}/sales/orders")


def test_existing_table_outside_root_cannot_be_written(tmp_path, fake_uc):
    catalog, _ = fake_uc
    catalog.add_table(
        UcTable(
            name=UcTableName("main", "sales", "orders"),
            table_type="EXTERNAL",
            data_source_format="DELTA",
            storage_location="abfss://other@acct.dfs.core.windows.net/orders",
        ),
    )
    with pytest.raises(LocationNotCoveredError):
        _materialize([orders], _io_manager(str(tmp_path)))


def test_hidden_existing_table_is_detected_after_registration(tmp_path, fake_uc):
    catalog, _ = fake_uc
    catalog.add_table(
        UcTable(
            name=UcTableName("main", "sales", "orders"),
            table_type="EXTERNAL",
            data_source_format="DELTA",
            storage_location=str(tmp_path / "somewhere_else"),
        ),
    )
    catalog.hidden.add("main.sales.orders")
    with pytest.raises(TableRegistrationError, match="already exists in Unity Catalog at"):
        _materialize([orders], _io_manager(str(tmp_path)))


@pytest.mark.usefixtures("fake_uc")
def test_registration_requires_warehouse(tmp_path):
    with pytest.raises(TableRegistrationError, match="no `warehouse_id` is configured"):
        _materialize([orders], _io_manager(str(tmp_path), warehouse_id=None))
    # data is written, so a re-run with a warehouse registers it
    assert DeltaTable(f"{tmp_path}/sales/orders").version() == 0


def test_registration_permission_error_is_explained(tmp_path, fake_uc):
    _, warehouse = fake_uc
    warehouse.fail_with = RuntimeError(
        "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have CREATE TABLE "
        "on Schema 'main.sales'. SQLSTATE: 42501",
    )
    with pytest.raises(TableRegistrationError) as exc_info:
        _materialize([orders], _io_manager(str(tmp_path)))
    message = str(exc_info.value)
    assert "The data was written to" in message
    assert "sp-dagster@example.com" in message
    assert "CREATE EXTERNAL TABLE" in message


def test_register_tables_disabled(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    result = _materialize([orders], _io_manager(str(tmp_path), register_tables=False))
    assert result.success
    assert catalog.tables == {}
    assert warehouse.statements == []
    assert (
        "register_tables is disabled"
        in _output_metadata(result, "sales__orders")["unity_catalog/warnings"][0]
    )


@pytest.mark.usefixtures("fake_uc")
def test_write_requires_root_uri():
    with pytest.raises(Exception, match="requires `root_uri`"):
        _materialize([orders], _io_manager(None))


def test_column_comments_and_table_comment_override(tmp_path, fake_uc):
    catalog, warehouse = fake_uc

    @asset(
        name="orders",
        key_prefix=["sales"],
        description="ignored",
        metadata={
            "table_comment": "Curated orders",
            "dagster/column_schema": TableSchema(
                columns=[
                    TableColumn("id", "long", description="Order id"),
                    TableColumn("region", "string", description="Sales region's code"),
                    TableColumn("value", "double"),
                    TableColumn("missing", "string", description="not in table"),
                ],
            ),
        },
    )
    def commented() -> pl.DataFrame:
        return _df()

    result = _materialize([commented], _io_manager(str(tmp_path)))
    assert result.success
    table = catalog.tables["main.sales.orders"]
    assert table.comment == "Curated orders"
    comments = {c.name: c.comment for c in table.columns}
    assert comments == {"id": "Order id", "region": "Sales region's code", "value": None}
    assert (
        "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `region` COMMENT 'Sales region\\'s code'"
        in warehouse.statements
    )
    warnings = _output_metadata(result, "sales__orders")["unity_catalog/warnings"]
    assert any("`missing`" in w for w in warnings)

    warehouse.statements.clear()
    assert _materialize([commented], _io_manager(str(tmp_path))).success
    assert warehouse.statements == []


def test_primary_key_change_replaces_constraint(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success

    @asset(
        name="orders",
        key_prefix=["sales"],
        description="Orders table",
        metadata={"primary_key": ["id", "region"], "primary_key_name": "orders_key"},
    )
    def orders_new_pk() -> pl.DataFrame:
        return _df()

    warehouse.statements.clear()
    assert _materialize([orders_new_pk], _io_manager(str(tmp_path))).success
    assert warehouse.statements == [
        "ALTER TABLE `main`.`sales`.`orders` DROP PRIMARY KEY IF EXISTS",
        "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `region` SET NOT NULL",
        "ALTER TABLE `main`.`sales`.`orders` ADD CONSTRAINT `orders_key` PRIMARY KEY (`id`, `region`)",
    ]
    assert catalog.tables["main.sales.orders"].primary_key == ("id", "region")


def test_manage_flags_disable_metadata_statements(tmp_path, fake_uc):
    _, warehouse = fake_uc
    io_manager = _io_manager(str(tmp_path), manage_comments=False, manage_primary_keys=False)
    assert _materialize([orders], io_manager).success
    assert len(warehouse.statements) == 1
    assert warehouse.statements[0].startswith("CREATE TABLE")


# --- reads -------------------------------------------------------------------------------


def test_direct_read(tmp_path, fake_uc):
    _, warehouse = fake_uc
    result = _materialize([orders, orders_count], _io_manager(str(tmp_path)))
    assert result.success
    assert warehouse.queries == []
    assert result.output_for_node("sales__orders_count").to_dicts() == [{"n": 3}]


def test_warehouse_read_mode(tmp_path, fake_uc):
    _, warehouse = fake_uc
    io_manager = _io_manager(str(tmp_path), read_mode="warehouse")
    result = _materialize([orders, orders_count], io_manager)
    assert result.success
    assert warehouse.queries == ["SELECT * FROM `main`.`sales`.`orders`"]
    assert result.output_for_node("sales__orders_count").to_dicts() == [{"n": 3}]


def test_auto_reads_masked_table_through_warehouse(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    table = catalog.tables["main.sales.orders"]
    catalog.add_table(
        UcTable(
            **{
                **table.__dict__,
                "columns": tuple(
                    UcColumn(**{**c.__dict__, "has_mask": c.name == "region"})
                    for c in table.columns
                ),
            },
        ),
    )
    result = _materialize(
        [orders, orders_count],
        _io_manager(str(tmp_path)),
        selection=[orders_count],
    )
    assert result.success
    assert len(warehouse.queries) == 1

    with pytest.raises(DirectReadNotAllowedError, match="column masks"):
        _materialize(
            [orders, orders_count],
            _io_manager(str(tmp_path), read_mode="direct"),
            selection=[orders_count],
        )


def test_read_only_io_manager_reads_through_warehouse(tmp_path, fake_uc):
    """No root_uri / storage: e.g. reading another team's catalog."""
    catalog, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success

    result = _materialize([orders, orders_count], _io_manager(None), selection=[orders_count])
    assert result.success
    assert len(warehouse.queries) == 1
    assert result.output_for_node("sales__orders_count").to_dicts() == [{"n": 3}]


@pytest.mark.skipif(
    not _union_defaults_supported(),
    reason="this Dagster version requires storage_options to be passed explicitly",
)
def test_storage_options_can_be_omitted_for_read_only_use(tmp_path, fake_uc):
    _, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    read_only = UnityCatalogPolarsIOManager(
        catalog=CATALOG,
        databricks=DatabricksConfig(
            workspace_url="https://adb-1.dagster-delta.invalid",
            token="dapi-test",
            warehouse_id="wh",
        ),
    )
    result = _materialize([orders, orders_count], read_only, selection=[orders_count])
    assert result.success
    assert len(warehouse.queries) == 1


@pytest.mark.usefixtures("fake_uc")
def test_missing_input_table_names_principal(tmp_path):
    with pytest.raises(TableNotFoundOrNotVisibleError) as exc_info:
        _materialize([orders, orders_count], _io_manager(str(tmp_path)), selection=[orders_count])
    message = str(exc_info.value)
    assert "main.sales.orders" in message
    assert "sp-dagster@example.com" in message
    assert "USE SCHEMA on `main.sales`" in message


def test_warehouse_read_permission_error(tmp_path, fake_uc):
    _, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    warehouse.fail_with = RuntimeError(
        "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have SELECT on "
        "Table 'main.sales.orders'. SQLSTATE: 42501",
    )
    with pytest.raises(UnityCatalogPermissionError, match="not allowed to read main.sales.orders"):
        _materialize(
            [orders, orders_count],
            _io_manager(str(tmp_path), read_mode="warehouse"),
            selection=[orders_count],
        )


@pytest.mark.parametrize("read_mode", ["direct", "warehouse"])
def test_partitioned_reads_match_across_paths(tmp_path, fake_uc, read_mode: str):
    _, warehouse = fake_uc
    daily = DailyPartitionsDefinition(start_date="2024-01-01", end_date="2024-01-04")

    @asset(key_prefix=["sales"], partitions_def=daily, metadata={"partition_expr": "ts"})
    def events(context) -> pl.DataFrame:
        day = datetime.strptime(context.partition_key, "%Y-%m-%d")
        return pl.DataFrame(
            {"ts": [day, day.replace(hour=12)], "v": [1, 2]},
            schema={"ts": pl.Datetime("us", "UTC"), "v": pl.Int64},
        )

    @asset(
        key_prefix=["sales"],
        partitions_def=daily,
        ins={"events": AssetIn(key=["sales", "events"])},
        io_manager_key="mem",
    )
    def events_copy(events: pl.DataFrame) -> pl.DataFrame:
        return events

    writer = _io_manager(str(tmp_path))
    for key in ["2024-01-01", "2024-01-02", "2024-01-03"]:
        assert materialize(
            [events], resources={"io_manager": writer, "mem": mem_io_manager}, partition_key=key
        ).success

    reader = _io_manager(str(tmp_path), read_mode=read_mode)
    result = materialize(
        [events, events_copy],
        resources={"io_manager": reader, "mem": mem_io_manager},
        partition_key="2024-01-02",
        selection=[events_copy],
    )
    assert result.success
    df = result.output_for_node("sales__events_copy")
    # Older delta-rs versions put partition columns last; both paths agree, so compare by name.
    assert dict(df.schema) == {"ts": pl.Datetime("us", "UTC"), "v": pl.Int64}
    assert df.sort("v")["v"].to_list() == [1, 2]
    assert df["ts"].min() == datetime(2024, 1, 2, tzinfo=UTC)
    if read_mode == "warehouse":
        assert warehouse.queries == [
            "SELECT * FROM `main`.`sales`.`events` WHERE "
            "`ts` >= TIMESTAMP '2024-01-02 00:00:00+00:00' "
            "AND `ts` < TIMESTAMP '2024-01-03 00:00:00+00:00'",
        ]


def test_static_partitions_and_columns_through_warehouse(tmp_path, fake_uc):
    _, warehouse = fake_uc
    regions = StaticPartitionsDefinition(["EU", "US"])

    @asset(key_prefix=["sales"], partitions_def=regions, metadata={"partition_expr": "region"})
    def by_region(context) -> pl.DataFrame:
        return _df().filter(pl.col("region") == context.partition_key)

    @asset(
        key_prefix=["sales"],
        partitions_def=regions,
        ins={"by_region": AssetIn(key=["sales", "by_region"], metadata={"columns": ["id"]})},
        io_manager_key="mem",
    )
    def ids(by_region: pl.LazyFrame) -> pl.DataFrame:
        return by_region.collect()

    writer = _io_manager(str(tmp_path))
    for key in ["EU", "US"]:
        assert materialize(
            [by_region], resources={"io_manager": writer, "mem": mem_io_manager}, partition_key=key
        ).success

    result = materialize(
        [by_region, ids],
        resources={
            "io_manager": _io_manager(str(tmp_path), read_mode="warehouse"),
            "mem": mem_io_manager,
        },
        partition_key="EU",
        selection=[ids],
    )
    assert result.success
    assert warehouse.queries == [
        "SELECT `id` FROM `main`.`sales`.`by_region` WHERE `region` = 'EU'"
    ]
    assert sorted(result.output_for_node("sales__ids")["id"].to_list()) == [1, 3]


def test_catalog_and_table_metadata_overrides(tmp_path, fake_uc):
    catalog, _ = fake_uc

    @asset(key_prefix=["sales"], metadata={"catalog": "other", "table": "renamed"})
    def overridden() -> pl.DataFrame:
        return _df()

    result = _materialize([overridden], _io_manager(str(tmp_path)))
    assert result.success
    assert "other.sales.renamed" in catalog.tables
    assert (
        _output_metadata(result, "sales__overridden")["dagster/table_name"] == "other.sales.renamed"
    )


@pytest.mark.usefixtures("fake_uc")
def test_pyarrow_io_manager_warehouse_read(tmp_path):
    @asset(key_prefix=["sales"])
    def arrow_orders() -> pa.Table:
        return _df().to_arrow()

    @asset(
        key_prefix=["sales"],
        ins={"arrow_orders": AssetIn(key=["sales", "arrow_orders"])},
        io_manager_key="mem",
    )
    def arrow_count(arrow_orders: pa.Table) -> pa.Table:
        return pa.table({"n": [arrow_orders.num_rows]})

    io_manager = _io_manager(str(tmp_path), cls=UnityCatalogPyarrowIOManager, read_mode="warehouse")
    result = _materialize([arrow_orders, arrow_count], io_manager)
    assert result.success
    assert result.output_for_node("sales__arrow_count").to_pylist() == [{"n": 3}]


def test_token_generator_is_passed_to_the_client(tmp_path, fake_uc):
    catalog, _ = fake_uc

    def token_generator() -> str:
        return "entra-token"

    io_manager = UnityCatalogPolarsIOManager(
        catalog=CATALOG,
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        databricks=DatabricksConfig(
            workspace_url="https://adb-1.dagster-delta.invalid",
            warehouse_id="wh",
        ),
        token_generator=token_generator,
    )
    assert _materialize([orders], io_manager).success
    assert catalog.token_generators == [token_generator]


def test_without_token_generator_none_is_passed(tmp_path, fake_uc):
    catalog, _ = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    assert catalog.token_generators == [None]


# --- debug limit, upstream defaults, token refresh ----------------------------------------


@pytest.mark.parametrize("read_mode", ["direct", "warehouse"])
def test_debug_limit_on_both_paths(tmp_path, fake_uc, read_mode: str):
    _, warehouse = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    reader = _io_manager(str(tmp_path), read_mode=read_mode, debug_limit=2)
    result = _materialize([orders, orders_count], reader, selection=[orders_count])
    assert result.success
    assert result.output_for_node("sales__orders_count").to_dicts() == [{"n": 2}]
    if read_mode == "warehouse":
        assert warehouse.queries == ["SELECT * FROM `main`.`sales`.`orders` LIMIT 2"]


@pytest.mark.parametrize("read_mode", ["direct", "warehouse"])
@pytest.mark.usefixtures("fake_uc")
def test_upstream_predicate_and_columns_are_input_defaults(tmp_path, read_mode: str):
    @asset(
        name="orders",
        key_prefix=["sales"],
        metadata={"predicate": "region = 'EU'", "columns": ["id", "region"]},
    )
    def eu_orders() -> pl.DataFrame:
        return _df()

    @asset(
        key_prefix=["sales"], ins={"orders": AssetIn(key=["sales", "orders"])}, io_manager_key="mem"
    )
    def defaults(orders: pl.DataFrame) -> pl.DataFrame:
        return orders

    @asset(
        key_prefix=["sales"],
        ins={"orders": AssetIn(key=["sales", "orders"], metadata={"predicate": "id = 2"})},
        io_manager_key="mem",
    )
    def overridden(orders: pl.DataFrame) -> pl.DataFrame:
        return orders

    assert _materialize([eu_orders], _io_manager(str(tmp_path))).success
    result = materialize(
        [eu_orders, defaults, overridden],
        resources={
            "io_manager": _io_manager(str(tmp_path), read_mode=read_mode),
            "mem": mem_io_manager,
        },
        selection=[defaults, overridden],
    )
    assert result.success
    assert result.output_for_node("sales__defaults").sort("id").to_dicts() == [
        {"id": 1, "region": "EU"},
        {"id": 3, "region": "EU"},
    ]
    assert result.output_for_node("sales__overridden").to_dicts() == [{"id": 2, "region": "US"}]


def test_token_generator_refreshes_per_operation(tmp_path, fake_uc):
    catalog, warehouse = fake_uc
    calls: list[int] = []

    def token_generator() -> str:
        calls.append(1)
        return "tok"

    io_manager = UnityCatalogPolarsIOManager(
        catalog=CATALOG,
        root_uri=str(tmp_path),
        storage_options=LocalConfig(),
        databricks=DatabricksConfig(
            workspace_url="https://adb-1.dagster-delta.invalid", warehouse_id="wh"
        ),
        token_generator=token_generator,
    )
    result = materialize(
        [orders, orders_count],
        resources={"io_manager": io_manager, "mem": mem_io_manager},
    )
    assert result.success
    # write orders: before and after the write; read orders: once
    assert catalog.token_refreshes == 3
    # one IO manager (client + warehouse) for this in-process run, both using the generator
    assert catalog.token_generators == [token_generator]
    assert warehouse.token_generators == [token_generator]


# --- fallbacks ------------------------------------------------------------------------------


def _replace_column(catalog: FakeUnityCatalog, full_name: str, name: str, **changes) -> None:
    table = catalog.tables[full_name]
    columns = tuple(
        UcColumn(**{**c.__dict__, **changes}) if c.name == name else c for c in table.columns
    )
    catalog.add_table(UcTable(**{**table.__dict__, "columns": columns}))


@pytest.fixture
def read_warnings(monkeypatch) -> list[str]:
    import dagster_delta.unity_catalog._read as read_module

    messages: list[str] = []
    monkeypatch.setattr(
        read_module.logger,
        "warning",
        lambda msg, *args: messages.append(msg % args),
    )
    return messages


def test_unmappable_column_type_is_returned_uncast(tmp_path, fake_uc, read_warnings):
    catalog, _ = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    _replace_column(
        catalog,
        "main.sales.orders",
        "value",
        type_json=None,
        type_name="GEOMETRY",
        type_text="geometry(4326)",
    )
    result = _materialize(
        [orders, orders_count],
        _io_manager(str(tmp_path), read_mode="warehouse"),
        selection=[orders_count],
    )
    assert result.success
    assert any("['value']" in m and "could not be cast" in m for m in read_warnings)


def test_failed_cast_is_returned_uncast(tmp_path, fake_uc, read_warnings):
    catalog, _ = fake_uc
    assert _materialize([orders], _io_manager(str(tmp_path))).success
    # UC claims `region` is an INT; the warehouse returns strings that cannot be cast.
    _replace_column(catalog, "main.sales.orders", "region", type_json=None, type_name="INT")

    @asset(
        key_prefix=["sales"], ins={"orders": AssetIn(key=["sales", "orders"])}, io_manager_key="mem"
    )
    def regions(orders: pl.DataFrame) -> pl.DataFrame:
        return orders.select("region")

    result = materialize(
        [orders, regions],
        resources={
            "io_manager": _io_manager(str(tmp_path), read_mode="warehouse"),
            "mem": mem_io_manager,
        },
        selection=[regions],
    )
    assert result.success
    assert result.output_for_node("sales__regions")["region"].dtype == pl.String
    assert any("['region']" in m for m in read_warnings)


def _regions_partitioned(tmp_path, catalog: FakeUnityCatalog):  # noqa: ANN202
    regions = StaticPartitionsDefinition(["EU", "US"])

    @asset(key_prefix=["sales"], partitions_def=regions, metadata={"partition_expr": "region"})
    def by_region(context) -> pl.DataFrame:
        return _df().filter(pl.col("region") == context.partition_key)

    @asset(
        key_prefix=["sales"],
        partitions_def=regions,
        ins={"by_region": AssetIn(key=["sales", "by_region"])},
        io_manager_key="mem",
    )
    def copy(by_region: pl.DataFrame) -> pl.DataFrame:
        return by_region

    writer = _io_manager(str(tmp_path))
    for key in ["EU", "US"]:
        assert materialize(
            [by_region],
            resources={"io_manager": writer, "mem": mem_io_manager},
            partition_key=key,
        ).success
    # UC reports a type the typed filters cannot handle for the partition column.
    _replace_column(catalog, "main.sales.by_region", "region", type_json=None, type_name="GEOMETRY")
    return by_region, copy


def test_partition_filter_without_string_fallback_fails(tmp_path, fake_uc):
    catalog, _ = fake_uc
    by_region, copy = _regions_partitioned(tmp_path, catalog)
    with pytest.raises(Exception, match="string_partition_fallback"):
        materialize(
            [by_region, copy],
            resources={
                "io_manager": _io_manager(str(tmp_path), read_mode="warehouse"),
                "mem": mem_io_manager,
            },
            partition_key="EU",
            selection=[copy],
        )


def test_partition_filter_string_fallback(tmp_path, fake_uc, read_warnings):
    catalog, warehouse = fake_uc
    by_region, copy = _regions_partitioned(tmp_path, catalog)
    result = materialize(
        [by_region, copy],
        resources={
            "io_manager": _io_manager(
                str(tmp_path),
                read_mode="warehouse",
                string_partition_fallback=True,
            ),
            "mem": mem_io_manager,
        },
        partition_key="EU",
        selection=[copy],
    )
    assert result.success
    assert warehouse.queries == ["SELECT * FROM `main`.`sales`.`by_region` WHERE `region` = 'EU'"]
    assert sorted(result.output_for_node("sales__copy")["id"].to_list()) == [1, 3]
    assert any("comparing partition keys as strings" in m for m in read_warnings)
