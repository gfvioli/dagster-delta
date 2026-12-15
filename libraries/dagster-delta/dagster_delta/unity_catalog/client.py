"""Thin wrapper around ``databricks-sdk`` for Unity Catalog table lookups."""

from __future__ import annotations

from typing import TYPE_CHECKING

from dagster_delta.unity_catalog._deps import import_databricks_sdk
from dagster_delta.unity_catalog._token import TokenGeneratorCredentials
from dagster_delta.unity_catalog.errors import (
    UnityCatalogError,
    error_kind,
    permission_denied,
)
from dagster_delta.unity_catalog.table import UcTable, UcTableName

if TYPE_CHECKING:
    from collections.abc import Callable

    from databricks.sdk import WorkspaceClient

    from dagster_delta.unity_catalog.config import DatabricksConfig


class UnityCatalogClient:
    """Looks up Unity Catalog tables through the Databricks REST API."""

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        token_credentials: TokenGeneratorCredentials | None = None,
    ):
        self._ws = workspace_client
        self._token_credentials = token_credentials
        self._principal: str | None = None
        self._principal_resolved = False

    @classmethod
    def from_config(
        cls,
        config: DatabricksConfig,
        token_generator: Callable[[], str] | None = None,
    ) -> UnityCatalogClient:
        """Create a client using the configured authentication method.

        Args:
            config: Workspace and authentication settings.
            token_generator: Optional non-cached callable returning a Databricks access token.
                It is called again for every `refresh_token()`.
        """
        sdk = import_databricks_sdk()
        credentials = None
        if token_generator is not None:
            config.validate_token_generator(token_generator)
            credentials = TokenGeneratorCredentials(token_generator)
        return cls(sdk.WorkspaceClient(config=config.sdk_config(credentials)), credentials)

    def refresh_token(self) -> None:
        """Fetch a new token from the `token_generator`, if one is used.

        Called at the start of every IO manager operation, like dagster-unity-catalog-polars
        calls its token generator for every query.
        """
        if self._token_credentials is not None:
            self._token_credentials.refresh()

    @property
    def workspace_client(self) -> WorkspaceClient:  # noqa: D102
        return self._ws

    def principal(self) -> str | None:
        """Best-effort name of the authenticated user / service principal (for error messages)."""
        if not self._principal_resolved:
            self._principal_resolved = True
            try:
                me = self._ws.current_user.me()
                self._principal = me.user_name or me.display_name or me.id
            except Exception:
                self._principal = None
        return self._principal

    def get_table(self, name: UcTableName) -> UcTable | None:
        """Fetch a table, or ``None`` if Unity Catalog reports it as not found.

        Note that Unity Catalog also reports tables the principal may not see as not found.

        Raises:
            UnityCatalogPermissionError: The principal may not read the table's metadata.
            UnityCatalogError: Any other Unity Catalog API failure.
        """
        try:
            info = self._ws.tables.get(name.full_name)
        except Exception as e:
            kind = error_kind(e)
            if kind == "not_found":
                return None
            if kind == "permission":
                raise permission_denied(
                    "read Unity Catalog metadata of",
                    name.full_name,
                    self.principal(),
                    e,
                ) from e
            raise UnityCatalogError(f"Failed to look up {name} in Unity Catalog: {e}") from e
        return UcTable.from_sdk(info)
