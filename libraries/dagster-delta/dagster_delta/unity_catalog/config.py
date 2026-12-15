from __future__ import annotations

import re
from collections.abc import Callable
from enum import StrEnum
from functools import cache
from typing import TYPE_CHECKING, Any

from dagster import Config
from pydantic import Field, field_validator, model_validator

if TYPE_CHECKING:
    from databricks.sdk.config import Config as SdkConfig

    from dagster_delta.unity_catalog._token import TokenGeneratorCredentials


class DatabricksAuthType(StrEnum):
    """Databricks authentication methods (``databricks-sdk`` unified auth ``auth_type`` values).

    - ``pat``: personal access token (``token``).
    - ``oauth-m2m``: Databricks service principal OAuth (``client_id`` / ``client_secret``).
    - ``azure-client-secret``: Microsoft Entra ID service principal
      (``azure_client_id`` / ``azure_client_secret`` / ``azure_tenant_id``).
    - ``azure-msi``: Azure managed identity (``azure_client_id`` for a user-assigned identity).
    - ``azure-cli``: the identity logged in with ``az login``.
    - ``databricks-cli``: the identity logged in with ``databricks auth login``.
    - ``env-oidc`` / ``file-oidc`` / ``github-oidc`` / ``azure-devops-oidc``: workload identity
      federation; configure the token source through the usual ``DATABRICKS_*`` env vars.
    - ``default``: let ``databricks-sdk`` pick, from explicit fields, ``DATABRICKS_*`` environment
      variables or a ``~/.databrickscfg`` ``profile``.
    - ``token-generator``: tokens come from a non-cached Python callable passed to the IO manager
      as ``token_generator`` (selected automatically when one is passed). It is called once per
      SQL warehouse connection and once per IO manager operation for REST calls.
    """

    pat = "pat"
    oauth_m2m = "oauth-m2m"
    azure_client_secret = "azure-client-secret"
    azure_msi = "azure-msi"
    azure_cli = "azure-cli"
    databricks_cli = "databricks-cli"
    env_oidc = "env-oidc"
    file_oidc = "file-oidc"
    github_oidc = "github-oidc"
    azure_devops_oidc = "azure-devops-oidc"
    default = "default"
    token_generator = "token-generator"


_REQUIRED_FIELDS: dict[DatabricksAuthType, tuple[str, ...]] = {
    DatabricksAuthType.pat: ("token",),
    DatabricksAuthType.oauth_m2m: ("client_id", "client_secret"),
    DatabricksAuthType.azure_client_secret: (
        "azure_client_id",
        "azure_client_secret",
        "azure_tenant_id",
    ),
}

# Auth types whose credentials are fully given by this config. For these, ambient DATABRICKS_*
# environment variables and ~/.databrickscfg are ignored, so that e.g. a DATABRICKS_CLIENT_ID on
# the machine cannot change which identity is used (or break OAuth discovery for a PAT).
_ISOLATED_AUTH_TYPES = frozenset(_REQUIRED_FIELDS)

# HTTP paths of a SQL warehouse ("endpoints" is the legacy name), optionally with a query string.
_WAREHOUSE_PATH_RE = re.compile(r"/?sql/1\.0/(?:warehouses|endpoints)/([^/?#\s]+)/?(?:\?.*)?")

_CREDENTIAL_FIELDS = (
    "token",
    "client_id",
    "client_secret",
    "azure_client_id",
    "azure_client_secret",
    "azure_tenant_id",
    "azure_workspace_resource_id",
    "profile",
)


class DatabricksConfig(Config):
    """Connection and authentication settings for the Databricks workspace hosting Unity Catalog.

    The same credentials are used for Unity Catalog REST calls and for the SQL warehouse.
    Pass secrets through environment variables, e.g. ``token=EnvVar("DATABRICKS_TOKEN")``.

    If `auth_type` is omitted it is inferred from the fields that are set: ``token`` -> ``pat``,
    ``client_id``/``client_secret`` -> ``oauth-m2m``, ``azure_client_secret`` ->
    ``azure-client-secret``, otherwise ``default`` (SDK unified auth).
    """

    workspace_url: str = Field(
        description="Workspace URL, e.g. https://adb-1234567890.12.azuredatabricks.net",
    )
    auth_type: DatabricksAuthType | None = Field(
        default=None,
        description="Authentication method. Inferred from the configured credentials if omitted.",
    )
    token: str | None = Field(default=None, description="Personal access token (`pat`).")
    client_id: str | None = Field(
        default=None,
        description="Databricks service principal application ID (`oauth-m2m`).",
    )
    client_secret: str | None = Field(
        default=None,
        description="Databricks service principal OAuth secret (`oauth-m2m`).",
    )
    azure_client_id: str | None = Field(
        default=None,
        description="Entra ID application ID (`azure-client-secret`, user-assigned `azure-msi`).",
    )
    azure_client_secret: str | None = Field(
        default=None,
        description="Entra ID client secret (`azure-client-secret`).",
    )
    azure_tenant_id: str | None = Field(
        default=None,
        description="Entra ID tenant ID (`azure-client-secret`).",
    )
    azure_workspace_resource_id: str | None = Field(
        default=None,
        description="Azure resource ID of the workspace (optional for Azure auth types).",
    )
    profile: str | None = Field(
        default=None,
        description="~/.databrickscfg profile to read settings from (`default` / CLI auth).",
    )
    warehouse_id: str | None = Field(
        default=None,
        description=(
            "SQL warehouse used for warehouse reads and for registering tables / syncing "
            "metadata: either the ID (`abc123`) or its HTTP path (`/sql/1.0/warehouses/abc123`, "
            "as used by dagster-unity-catalog-polars' `endpoint`). Required unless all reads are "
            "direct and no tables need registering."
        ),
    )
    http_timeout_seconds: int | None = Field(
        default=None,
        description="Timeout for Databricks REST calls (SDK default if omitted).",
    )

    @field_validator("workspace_url")
    @classmethod
    def _normalize_workspace_url(cls, value: str) -> str:
        value = value.strip().rstrip("/")
        if not value:
            raise ValueError("workspace_url must not be empty.")
        if not value.startswith(("https://", "http://")):
            value = f"https://{value}"
        return value

    @field_validator("warehouse_id")
    @classmethod
    def _normalize_warehouse_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            return None
        match = _WAREHOUSE_PATH_RE.fullmatch(value)
        if match:
            return match.group(1)
        if "/" in value:
            raise ValueError(
                f"warehouse_id must be a SQL warehouse ID or '/sql/1.0/warehouses/<id>', got {value!r}.",
            )
        return value

    @model_validator(mode="after")
    def _validate_credentials(self) -> DatabricksConfig:
        auth_type = self.resolved_auth_type
        missing = [f for f in _REQUIRED_FIELDS.get(auth_type, ()) if not getattr(self, f)]
        if missing:
            raise ValueError(f"auth_type '{auth_type}' requires {missing} to be set.")
        return self

    @property
    def resolved_auth_type(self) -> DatabricksAuthType:
        """The configured `auth_type`, or the one inferred from the credential fields."""
        if self.auth_type is not None:
            return DatabricksAuthType(self.auth_type)
        if self.token:
            return DatabricksAuthType.pat
        if self.client_id or self.client_secret:
            return DatabricksAuthType.oauth_m2m
        if self.azure_client_secret:
            return DatabricksAuthType.azure_client_secret
        return DatabricksAuthType.default

    def sdk_config_kwargs(self) -> dict[str, Any]:
        """Keyword arguments for ``databricks.sdk.config.Config``."""
        auth_type = self.resolved_auth_type
        kwargs: dict[str, Any] = {
            "host": self.workspace_url,
            "product": "dagster-delta",
            "product_version": _product_version(),
        }
        if auth_type != DatabricksAuthType.default:
            # Pin the method so ambient credentials (env vars, ~/.databrickscfg) are not
            # silently picked up instead.
            kwargs["auth_type"] = auth_type.value
        for name in _CREDENTIAL_FIELDS:
            value = getattr(self, name)
            if value:
                kwargs[name] = value
        if self.http_timeout_seconds is not None:
            kwargs["http_timeout_seconds"] = self.http_timeout_seconds
        return kwargs

    def sdk_config(
        self,
        token_generator: Callable[[], str] | TokenGeneratorCredentials | None = None,
    ) -> SdkConfig:
        """Build a ``databricks-sdk`` ``Config``.

        Args:
            token_generator: Optional non-cached callable returning a Databricks access token
                (or a `TokenGeneratorCredentials` wrapping one). Used instead of the configured
                credentials.
        """
        from dagster_delta.unity_catalog._deps import import_databricks_sdk

        import_databricks_sdk()
        from databricks.sdk.config import Config as SdkConfig

        if token_generator is not None or self.auth_type == DatabricksAuthType.token_generator:
            return self._token_generator_sdk_config(token_generator)
        if self.resolved_auth_type in _ISOLATED_AUTH_TYPES:
            return _isolated_sdk_config_class()(**self.sdk_config_kwargs())
        return SdkConfig(**self.sdk_config_kwargs())

    def validate_token_generator(self, token_generator: object | None) -> None:
        """Check that a token generator is (not) combined with the configured credentials."""
        if token_generator is None:
            if self.auth_type == DatabricksAuthType.token_generator:
                raise ValueError(
                    "auth_type 'token-generator' requires a `token_generator` callable on the IO "
                    "manager.",
                )
            return
        if self.auth_type not in (None, DatabricksAuthType.token_generator):
            raise ValueError(
                f"A `token_generator` was passed, but auth_type is '{self.auth_type}'. Remove "
                "auth_type or set it to 'token-generator'.",
            )
        conflicting = [name for name in _CREDENTIAL_FIELDS if getattr(self, name)]
        if conflicting:
            raise ValueError(
                f"A `token_generator` was passed together with {conflicting}; use one or the other.",
            )

    def _token_generator_sdk_config(
        self,
        token_generator: Callable[[], str] | TokenGeneratorCredentials | None,
    ) -> SdkConfig:
        from dagster_delta.unity_catalog._token import (
            TokenGeneratorCredentials,
            token_generator_credentials_strategy,
        )

        self.validate_token_generator(token_generator)
        assert token_generator is not None
        credentials = (
            token_generator
            if isinstance(token_generator, TokenGeneratorCredentials)
            else TokenGeneratorCredentials(token_generator)
        )
        kwargs: dict[str, Any] = {
            "host": self.workspace_url,
            "product": "dagster-delta",
            "product_version": _product_version(),
            "credentials_strategy": token_generator_credentials_strategy(credentials),
        }
        if self.http_timeout_seconds is not None:
            kwargs["http_timeout_seconds"] = self.http_timeout_seconds
        return _isolated_sdk_config_class()(**kwargs)

    @property
    def server_hostname(self) -> str:
        """Hostname without scheme, as expected by ``databricks-sql-connector``."""
        return self.workspace_url.split("://", 1)[1]

    @property
    def http_path(self) -> str:
        """SQL warehouse HTTP path for ``databricks-sql-connector``."""
        if not self.warehouse_id:
            raise ValueError("`warehouse_id` must be configured to use the SQL warehouse.")
        return f"/sql/1.0/warehouses/{self.warehouse_id}"


@cache
def _isolated_sdk_config_class() -> type[SdkConfig]:
    from databricks.sdk.config import Config as SdkConfig

    class _IsolatedSdkConfig(SdkConfig):
        """SDK Config that only uses explicitly passed settings."""

        def _load_from_env(self) -> None:
            pass

        def _known_file_config_loader(self) -> None:
            pass

    # `Config.attributes()` discovers settings from `cls.__dict__` and caches them per class,
    # so a subclass would otherwise see no settings at all.
    _IsolatedSdkConfig._attributes = list(SdkConfig.attributes())  # type: ignore[attr-defined]
    return _IsolatedSdkConfig


def sql_credentials_provider(
    sdk_config: SdkConfig,
) -> Callable[[], Callable[[], dict[str, str]]]:
    """Adapt an SDK ``Config`` to ``databricks-sql-connector``'s ``credentials_provider``.

    The connector calls the provider once to get a header factory, and the header factory on
    every request; ``Config.authenticate`` refreshes tokens as needed for every auth type.
    """
    return lambda: sdk_config.authenticate


def _product_version() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("dagster-delta")
    except PackageNotFoundError:
        return "0.0.0"
