from contextlib import contextmanager
from types import SimpleNamespace

import pyarrow as pa
import pytest

import dagster_delta.unity_catalog.warehouse as warehouse_module
from dagster_delta.unity_catalog import DatabricksConfig
from dagster_delta.unity_catalog.warehouse import SqlWarehouse


class _Cursor:
    def __init__(self, log: list):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, statement: str) -> None:
        self.log.append(statement)

    def fetchall_arrow(self) -> pa.Table:
        return pa.table({"a": [1]})


def _fake_sql(log: list, connect_kwargs: list) -> SimpleNamespace:
    @contextmanager
    def connect(**kwargs):  # noqa: ANN202
        connect_kwargs.append(kwargs)
        yield SimpleNamespace(cursor=lambda: _Cursor(log))

    return SimpleNamespace(connect=connect)


def test_warehouse_uses_sdk_credentials(monkeypatch):
    log: list = []
    connect_kwargs: list = []
    monkeypatch.setattr(
        warehouse_module, "import_databricks_sql", lambda: _fake_sql(log, connect_kwargs)
    )
    sdk_config = SimpleNamespace(authenticate=lambda: {"Authorization": "Bearer from-sdk"})
    config = DatabricksConfig(workspace_url="https://h.example.com", token="t", warehouse_id="w1")
    warehouse = SqlWarehouse(config, sdk_config)  # type: ignore[arg-type]

    assert warehouse.available
    assert warehouse.fetch_arrow("SELECT 1").to_pylist() == [{"a": 1}]
    warehouse.execute(["A", "B"])
    warehouse.execute([])

    assert log == ["SELECT 1", "A", "B"]
    assert len(connect_kwargs) == 2
    kwargs = connect_kwargs[0]
    assert kwargs["server_hostname"] == "h.example.com"
    assert kwargs["http_path"] == "/sql/1.0/warehouses/w1"
    assert "access_token" not in kwargs
    assert kwargs["credentials_provider"]()() == {"Authorization": "Bearer from-sdk"}


def test_warehouse_unavailable_without_id():
    config = DatabricksConfig(workspace_url="https://h", token="t")
    warehouse = SqlWarehouse(config, SimpleNamespace())  # type: ignore[arg-type]
    assert not warehouse.available
    with pytest.raises(ValueError, match="warehouse_id"):
        warehouse.fetch_arrow("SELECT 1")
