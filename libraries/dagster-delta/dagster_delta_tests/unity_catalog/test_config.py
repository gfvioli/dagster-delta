import pytest

from dagster_delta.unity_catalog import DatabricksAuthType, DatabricksConfig
from dagster_delta.unity_catalog.config import sql_credentials_provider

HOST = "https://adb-1.dagster-delta.invalid"


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"token": "dapi"}, DatabricksAuthType.pat),
        ({"client_id": "id", "client_secret": "s"}, DatabricksAuthType.oauth_m2m),
        (
            {"azure_client_id": "id", "azure_client_secret": "s", "azure_tenant_id": "t"},
            DatabricksAuthType.azure_client_secret,
        ),
        ({}, DatabricksAuthType.default),
        ({"profile": "dev"}, DatabricksAuthType.default),
        ({"azure_client_id": "mi-client-id"}, DatabricksAuthType.default),
    ],
)
def test_auth_type_is_inferred(fields: dict, expected: DatabricksAuthType):
    assert DatabricksConfig(workspace_url=HOST, **fields).resolved_auth_type == expected


@pytest.mark.parametrize(
    ("auth_type", "fields", "missing"),
    [
        ("pat", {}, "token"),
        ("oauth-m2m", {"client_id": "id"}, "client_secret"),
        (
            "azure-client-secret",
            {"azure_client_id": "id", "azure_client_secret": "s"},
            "azure_tenant_id",
        ),
    ],
)
def test_required_fields_are_validated(auth_type: str, fields: dict, missing: str):
    with pytest.raises(ValueError, match=missing):
        DatabricksConfig(workspace_url=HOST, auth_type=auth_type, **fields)  # type: ignore[arg-type]


def test_sdk_kwargs_pin_auth_type_and_omit_unset_fields():
    config = DatabricksConfig(
        workspace_url="adb-1.dagster-delta.invalid/",
        client_id="id",
        client_secret="secret",
        http_timeout_seconds=30,
    )
    kwargs = config.sdk_config_kwargs()
    assert kwargs["host"] == HOST
    assert kwargs["auth_type"] == "oauth-m2m"
    assert kwargs["client_id"] == "id"
    assert kwargs["client_secret"] == "secret"
    assert kwargs["http_timeout_seconds"] == 30
    assert kwargs["product"] == "dagster-delta"
    assert "token" not in kwargs
    assert "azure_client_id" not in kwargs


@pytest.mark.parametrize("auth_type", ["azure-cli", "azure-msi", "databricks-cli", "env-oidc"])
def test_explicit_auth_types_without_secrets(auth_type: str):
    kwargs = DatabricksConfig(workspace_url=HOST, auth_type=auth_type).sdk_config_kwargs()  # type: ignore[arg-type]
    assert kwargs["auth_type"] == auth_type


def test_default_auth_does_not_pin_auth_type():
    kwargs = DatabricksConfig(workspace_url=HOST, profile="dev").sdk_config_kwargs()
    assert "auth_type" not in kwargs
    assert kwargs["profile"] == "dev"


def test_user_assigned_managed_identity():
    kwargs = DatabricksConfig(
        workspace_url=HOST,
        auth_type="azure-msi",  # type: ignore[arg-type]
        azure_client_id="mi-client-id",
    ).sdk_config_kwargs()
    assert kwargs == kwargs | {"auth_type": "azure-msi", "azure_client_id": "mi-client-id"}


def test_pat_sdk_config_is_built_without_network(monkeypatch):
    pytest.importorskip("databricks.sdk")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "ambient")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "ambient")
    sdk_config = DatabricksConfig(workspace_url=HOST, token="dapi-xyz").sdk_config()
    assert sdk_config.auth_type == "pat"
    assert sdk_config.authenticate() == {"Authorization": "Bearer dapi-xyz"}

    header_factory = sql_credentials_provider(sdk_config)()
    assert header_factory() == {"Authorization": "Bearer dapi-xyz"}


def test_warehouse_paths():
    config = DatabricksConfig(workspace_url=HOST, token="t", warehouse_id="abc")
    assert config.server_hostname == "adb-1.dagster-delta.invalid"
    assert config.http_path == "/sql/1.0/warehouses/abc"
    with pytest.raises(ValueError, match="warehouse_id"):
        _ = DatabricksConfig(workspace_url=HOST, token="t").http_path


def test_empty_workspace_url_rejected():
    with pytest.raises(ValueError, match="workspace_url"):
        DatabricksConfig(workspace_url="  ", token="t")


def test_secret_based_auth_ignores_ambient_env_and_config_file(monkeypatch, tmp_path):
    pytest.importorskip("databricks.sdk")
    cfg = tmp_path / ".databrickscfg"
    cfg.write_text(
        "[DEFAULT]\nhost = https://other.example.com\nclient_id = from-file\nclient_secret = s\n"
    )
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", str(cfg))
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "ambient")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "ambient")
    monkeypatch.setenv("DATABRICKS_WAREHOUSE_ID", "ambient")

    sdk_config = DatabricksConfig(workspace_url=HOST, token="dapi-xyz").sdk_config()
    assert sdk_config.host == HOST
    assert sdk_config.client_id is None
    assert sdk_config.client_secret is None
    assert sdk_config.authenticate() == {"Authorization": "Bearer dapi-xyz"}


def test_default_auth_still_uses_environment(monkeypatch):
    pytest.importorskip("databricks.sdk")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-from-env")
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)
    monkeypatch.setenv("DATABRICKS_CONFIG_FILE", "/nonexistent")
    sdk_config = DatabricksConfig(workspace_url=HOST).sdk_config()
    assert sdk_config.authenticate() == {"Authorization": "Bearer dapi-from-env"}


def test_isolated_config_works_in_fresh_interpreter():
    """Regression: SDK settings discovery is cached per class; must work as the first Config built."""
    pytest.importorskip("databricks.sdk")
    import subprocess
    import sys

    code = (
        "from databricks.sdk.config import Config\n"
        "Config._resolve_host_metadata = lambda self: None\n"
        "from dagster_delta.unity_catalog import DatabricksConfig\n"
        "c = DatabricksConfig(workspace_url='https://x.dagster-delta.invalid', token='t').sdk_config()\n"
        "assert c.host == 'https://x.dagster-delta.invalid', c.host\n"
        "assert c.authenticate() == {'Authorization': 'Bearer t'}\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "value",
    [
        "abc123",
        " abc123 ",
        "/sql/1.0/warehouses/abc123",
        "sql/1.0/warehouses/abc123/",
        "/sql/1.0/endpoints/abc123",
        "/sql/1.0/warehouses/abc123?o=1234567890",
    ],
)
def test_warehouse_id_accepts_id_and_http_path(value: str):
    config = DatabricksConfig(workspace_url=HOST, token="t", warehouse_id=value)
    assert config.warehouse_id == "abc123"
    assert config.http_path == "/sql/1.0/warehouses/abc123"


@pytest.mark.parametrize("value", ["/foo/bar", "sql/2.0/warehouses/abc", "https://h/sql/1.0/x"])
def test_warehouse_id_rejects_other_paths(value: str):
    with pytest.raises(ValueError, match="warehouse_id"):
        DatabricksConfig(workspace_url=HOST, token="t", warehouse_id=value)


def test_empty_warehouse_id_is_none():
    assert DatabricksConfig(workspace_url=HOST, token="t", warehouse_id="  ").warehouse_id is None
