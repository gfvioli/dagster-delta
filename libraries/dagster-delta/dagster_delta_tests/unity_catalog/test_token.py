from contextlib import contextmanager
from types import SimpleNamespace

import pyarrow as pa
import pytest

import dagster_delta.unity_catalog.warehouse as warehouse_module
from dagster_delta.unity_catalog import DatabricksConfig, UnityCatalogClient
from dagster_delta.unity_catalog._token import TokenGeneratorCredentials, generate_token
from dagster_delta.unity_catalog.warehouse import SqlWarehouse

HOST = "https://adb-1.dagster-delta.invalid"


class _Generator:
    """Non-cached token generator, like the ones used with dagster-unity-catalog-polars."""

    def __init__(self):
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        return f"tok{self.calls}"


def test_generate_token_normalizes():
    assert generate_token(lambda: "  Bearer abc \n") == "abc"
    assert generate_token(lambda: "dapi123") == "dapi123"


@pytest.mark.parametrize("bad", ["", "   ", None, 123])
def test_invalid_tokens_are_rejected(bad):
    with pytest.raises(ValueError, match="non-empty string"):
        generate_token(lambda: bad)  # type: ignore[arg-type, return-value]


def test_credentials_fetch_lazily_and_on_refresh():
    gen = _Generator()
    credentials = TokenGeneratorCredentials(gen)
    assert gen.calls == 0
    assert credentials.token() == "tok1"
    assert credentials.token() == "tok1"
    assert credentials.refresh() == "tok2"
    assert credentials.token() == "tok2"
    assert gen.calls == 2


def test_rest_client_gets_a_new_token_per_refresh():
    pytest.importorskip("databricks.sdk")
    gen = _Generator()
    client = UnityCatalogClient.from_config(DatabricksConfig(workspace_url=HOST), gen)
    config = client.workspace_client.config
    assert config.auth_type == "token-generator"
    assert gen.calls == 0  # nothing is fetched until it is needed

    client.refresh_token()  # start of an IO manager operation
    assert config.authenticate() == {"Authorization": "Bearer tok1"}
    assert config.authenticate() == {"Authorization": "Bearer tok1"}  # same operation
    client.refresh_token()  # next operation
    assert config.authenticate() == {"Authorization": "Bearer tok2"}
    assert gen.calls == 2


def test_refresh_without_generator_is_a_noop():
    client = UnityCatalogClient(SimpleNamespace())  # type: ignore[arg-type]
    client.refresh_token()


def test_ambient_credentials_are_ignored_with_token_generator(monkeypatch):
    pytest.importorskip("databricks.sdk")
    monkeypatch.setenv("DATABRICKS_TOKEN", "ambient")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "ambient")
    config = DatabricksConfig(workspace_url=HOST).sdk_config(lambda: "generated")
    assert config.token is None
    assert config.client_id is None
    assert config.authenticate() == {"Authorization": "Bearer generated"}


def test_warehouse_calls_generator_once_per_connection(monkeypatch):
    """Exactly like read_uc_table: access_token=token_generator() for every connection."""
    connects: list[dict] = []

    class _Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement: str) -> None:
            pass

        def fetchall_arrow(self) -> pa.Table:
            return pa.table({"a": [1]})

    @contextmanager
    def connect(**kwargs):  # noqa: ANN202
        connects.append(kwargs)
        yield SimpleNamespace(cursor=_Cursor)

    monkeypatch.setattr(
        warehouse_module, "import_databricks_sql", lambda: SimpleNamespace(connect=connect)
    )
    gen = _Generator()
    config = DatabricksConfig(workspace_url=HOST, warehouse_id="/sql/1.0/warehouses/abc")
    warehouse = SqlWarehouse(config, None, gen)

    warehouse.fetch_arrow("SELECT 1")
    warehouse.fetch_arrow("SELECT 2")
    warehouse.execute(["A", "B"])  # one connection for several statements

    assert [c["access_token"] for c in connects] == ["tok1", "tok2", "tok3"]
    assert all("credentials_provider" not in c for c in connects)
    assert connects[0]["http_path"] == "/sql/1.0/warehouses/abc"
    assert connects[0]["use_cloud_fetch"] is True
    assert gen.calls == 3


@pytest.mark.parametrize(
    ("fields", "match"),
    [
        ({"auth_type": "pat", "token": "t"}, "auth_type is 'pat'"),
        ({"token": "t"}, r"together with \['token'\]"),
        ({"client_id": "id", "client_secret": "s"}, "together with"),
    ],
)
def test_token_generator_conflicts(fields: dict, match: str):
    with pytest.raises(ValueError, match=match):
        DatabricksConfig(workspace_url=HOST, **fields).validate_token_generator(lambda: "x")
    pytest.importorskip("databricks.sdk")
    with pytest.raises(ValueError, match=match):
        UnityCatalogClient.from_config(DatabricksConfig(workspace_url=HOST, **fields), lambda: "x")


def test_token_generator_auth_type_requires_generator():
    pytest.importorskip("databricks.sdk")
    config = DatabricksConfig(workspace_url=HOST, auth_type="token-generator")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="requires a `token_generator`"):
        config.sdk_config()
    assert config.sdk_config(lambda: "x").authenticate() == {"Authorization": "Bearer x"}
