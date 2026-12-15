from types import SimpleNamespace

import pytest

pytest.importorskip("databricks.sdk")

from databricks.sdk.errors import NotFound, PermissionDenied  # noqa: E402
from databricks.sdk.service import catalog  # noqa: E402

from dagster_delta.unity_catalog import (  # noqa: E402
    DatabricksConfig,
    UcTableName,
    UnityCatalogClient,
    UnityCatalogError,
    UnityCatalogPermissionError,
)

NAME = UcTableName("main", "sales", "orders")


class _FakeTables:
    def __init__(self, result=None, error: Exception | None = None):
        self.result = result
        self.error = error
        self.calls: list[str] = []

    def get(self, full_name: str) -> object:
        self.calls.append(full_name)
        if self.error is not None:
            raise self.error
        return self.result


def _client(tables: _FakeTables) -> UnityCatalogClient:
    return UnityCatalogClient(SimpleNamespace(tables=tables))  # type: ignore[arg-type]


def test_get_table():
    tables = _FakeTables(
        catalog.TableInfo(
            catalog_name="main",
            schema_name="sales",
            name="orders",
            table_type=catalog.TableType.EXTERNAL,
            data_source_format=catalog.DataSourceFormat.DELTA,
            storage_location="abfss://lake@acct.dfs.core.windows.net/sales/orders",
            columns=[catalog.ColumnInfo(name="id", type_name=catalog.ColumnTypeName.LONG)],
        ),
    )
    table = _client(tables).get_table(NAME)
    assert tables.calls == ["main.sales.orders"]
    assert table is not None
    assert table.name == NAME
    assert table.is_external
    assert [c.name for c in table.columns] == ["id"]


def test_get_table_not_found_returns_none():
    assert _client(_FakeTables(error=NotFound("TABLE_DOES_NOT_EXIST"))).get_table(NAME) is None


def test_get_table_permission_denied():
    with pytest.raises(UnityCatalogPermissionError, match="main.sales.orders"):
        _client(_FakeTables(error=PermissionDenied("nope"))).get_table(NAME)


def test_get_table_other_errors_are_wrapped():
    with pytest.raises(UnityCatalogError, match="Failed to look up main.sales.orders"):
        _client(_FakeTables(error=RuntimeError("boom"))).get_table(NAME)


def test_from_config_uses_pat_auth_only(monkeypatch):
    # Ambient credentials must not leak into the client.
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "ambient-id")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "ambient-secret")
    config = DatabricksConfig(workspace_url="adb-123.dagster-delta.invalid/", token="dapi-xyz")
    ws = UnityCatalogClient.from_config(config).workspace_client
    assert ws.config.auth_type == "pat"
    assert ws.config.host == "https://adb-123.dagster-delta.invalid"
    assert ws.config.token == "dapi-xyz"


def test_databricks_config():
    config = DatabricksConfig(
        workspace_url=" https://adb-123.dagster-delta.invalid/ ",
        token="t",
        warehouse_id="abc123",
    )
    assert config.workspace_url == "https://adb-123.dagster-delta.invalid"
    assert config.server_hostname == "adb-123.dagster-delta.invalid"
    assert config.http_path == "/sql/1.0/warehouses/abc123"

    with pytest.raises(ValueError, match="warehouse_id"):
        _ = DatabricksConfig(workspace_url="h", token="t").http_path
