import pytest

from dagster_delta.unity_catalog import (
    DirectReadNotAllowedError,
    LocationNotCoveredError,
    ReadMode,
    ReadPath,
    UcColumn,
    UcTable,
    UcTableName,
    UnsupportedTableError,
    default_table_location,
    resolve_read_path,
    resolve_write_location,
)

ACCOUNT = "myacct"
ROOT = "az://lake/silver"
LOCATION = "abfss://lake@myacct.dfs.core.windows.net/silver/sales/orders"
NAME = UcTableName("main", "sales", "orders")


def _table(**overrides) -> UcTable:
    defaults = {
        "name": NAME,
        "table_type": "EXTERNAL",
        "data_source_format": "DELTA",
        "storage_location": LOCATION,
        "columns": (UcColumn("id", type_name="LONG"), UcColumn("region", type_name="STRING")),
    }
    return UcTable(**(defaults | overrides))


def test_table_name():
    assert NAME.full_name == "main.sales.orders"
    assert str(NAME) == "main.sales.orders"
    assert NAME.quoted == "`main`.`sales`.`orders`"
    assert UcTableName("c", "s", "we`ird").quoted == "`c`.`s`.`we``ird`"
    with pytest.raises(ValueError, match="schema name must not be empty"):
        UcTableName("c", "", "t")


def test_from_dict():
    table = UcTable.from_dict(
        {
            "catalog_name": "main",
            "schema_name": "sales",
            "name": "orders",
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": LOCATION,
            "columns": [
                {"name": "id", "type_name": "LONG", "position": 0},
                {
                    "name": "email",
                    "type_name": "STRING",
                    "position": 1,
                    "mask": {"function_name": "m"},
                },
            ],
            "properties": {"delta.minReaderVersion": "1"},
            "row_filter": {"function_name": "f", "input_column_names": ["id"]},
        },
    )
    assert table.name == NAME
    assert table.is_external
    assert table.is_delta
    assert table.has_row_filter
    assert table.masked_columns == ["email"]
    assert table.properties == {"delta.minReaderVersion": "1"}
    assert list(table.delta_schema().to_arrow().names) == ["id", "email"]


def test_from_sdk():
    catalog = pytest.importorskip("databricks.sdk.service.catalog")
    info = catalog.TableInfo(
        catalog_name="main",
        schema_name="sales",
        name="orders",
        table_type=catalog.TableType.MANAGED,
        data_source_format=catalog.DataSourceFormat.DELTA,
        storage_location="abfss://managed@uc.dfs.core.windows.net/__unitystorage/x",
        columns=[
            catalog.ColumnInfo(name="id", type_name=catalog.ColumnTypeName.LONG, position=0),
            catalog.ColumnInfo(
                name="email",
                type_name=catalog.ColumnTypeName.STRING,
                position=1,
                mask=catalog.ColumnMask(function_name="m"),
            ),
        ],
        comment="orders",
    )
    table = UcTable.from_sdk(info)
    assert table.table_type == "MANAGED"
    assert table.data_source_format == "DELTA"
    assert not table.is_external
    assert table.masked_columns == ["email"]
    assert not table.has_row_filter
    assert table.comment == "orders"


# --- read path ---------------------------------------------------------------------------


def test_auto_reads_covered_external_table_directly():
    assert resolve_read_path(_table(), ReadMode.auto, [ROOT], ACCOUNT) == (ReadPath.direct, [])
    assert resolve_read_path(_table(), "direct", [ROOT], ACCOUNT) == (ReadPath.direct, [])


def test_warehouse_mode_always_uses_warehouse():
    path, reasons = resolve_read_path(_table(), ReadMode.warehouse, [ROOT], ACCOUNT)
    assert path == ReadPath.warehouse
    assert reasons == ["read_mode is 'warehouse'"]


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"table_type": "MANAGED"}, "not EXTERNAL"),
        ({"table_type": "VIEW", "data_source_format": None}, "not DELTA"),
        ({"data_source_format": "PARQUET"}, "not DELTA"),
        ({"has_row_filter": True}, "row filter"),
        ({"columns": (UcColumn("email", type_name="STRING", has_mask=True),)}, "column masks"),
        ({"storage_location": None}, "no storage location"),
        (
            {"storage_location": "abfss://other@myacct.dfs.core.windows.net/x"},
            "not under any configured direct-read location",
        ),
    ],
)
def test_auto_falls_back_to_warehouse_and_direct_raises(overrides: dict, reason: str):
    table = _table(**overrides)

    path, reasons = resolve_read_path(table, ReadMode.auto, [ROOT], ACCOUNT)
    assert path == ReadPath.warehouse
    assert any(reason in r for r in reasons)

    with pytest.raises(DirectReadNotAllowedError, match=reason):
        resolve_read_path(table, ReadMode.direct, [ROOT], ACCOUNT)


def test_invalid_read_mode():
    with pytest.raises(ValueError):
        resolve_read_path(_table(), "sometimes", [ROOT], ACCOUNT)


# --- write location ----------------------------------------------------------------------


def test_default_table_location_matches_delta_io_manager_convention():
    assert (
        default_table_location("az://lake/silver/", "sales", "orders")
        == "az://lake/silver/sales/orders"
    )
    assert default_table_location("az://lake/silver", "", "orders") == "az://lake/silver/orders"
    assert default_table_location("az://lake/silver", None, "orders") == "az://lake/silver/orders"


def test_new_table_is_written_at_default_location():
    new_location = default_table_location(ROOT, "sales", "orders")
    assert resolve_write_location(None, new_location, [ROOT], ACCOUNT) == new_location


def test_existing_table_is_written_at_uc_location():
    # Even if the convention would put it elsewhere, UC's location wins.
    assert (
        resolve_write_location(_table(), "az://lake/silver/elsewhere", [ROOT], ACCOUNT) == LOCATION
    )


@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"table_type": "MANAGED"}, "Only Unity Catalog EXTERNAL Delta tables can be written"),
        ({"table_type": "VIEW"}, "VIEW table"),
        ({"data_source_format": "PARQUET"}, "only DELTA tables"),
        ({"storage_location": None}, "no storage location"),
    ],
)
def test_unsupported_existing_tables_are_rejected(overrides: dict, match: str):
    with pytest.raises(UnsupportedTableError, match=match):
        resolve_write_location(_table(**overrides), "az://lake/silver/x", [ROOT], ACCOUNT)


def test_uncovered_locations_are_rejected():
    outside = _table(storage_location="abfss://other@myacct.dfs.core.windows.net/x")
    with pytest.raises(LocationNotCoveredError, match="not under the configured storage root"):
        resolve_write_location(outside, "az://lake/silver/x", [ROOT], ACCOUNT)

    with pytest.raises(LocationNotCoveredError):
        resolve_write_location(None, "az://other/x", [ROOT], ACCOUNT)
