"""SQL warehouse access through ``databricks-sql-connector``."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from dagster_delta.unity_catalog._deps import import_databricks_sql
from dagster_delta.unity_catalog._token import generate_token
from dagster_delta.unity_catalog.config import DatabricksConfig, sql_credentials_provider

if TYPE_CHECKING:
    import pyarrow as pa
    from databricks.sdk.config import Config as SdkConfig

logger = logging.getLogger(__name__)


class SqlWarehouse:
    """Runs statements on the configured SQL warehouse with the configured credentials."""

    def __init__(
        self,
        config: DatabricksConfig,
        sdk_config: SdkConfig | None = None,
        token_generator: Callable[[], str] | None = None,
    ):
        """Create a warehouse client.

        Args:
            config: Workspace, authentication and warehouse settings.
            sdk_config: SDK config providing credentials (built from `config` if omitted).
            token_generator: Optional non-cached token generator. If given, it is called once per
                connection and the token is passed as ``access_token``, exactly like
                dagster-unity-catalog-polars' ``read_uc_table``.
        """
        self._config = config
        self._sdk_config = sdk_config
        self._token_generator = token_generator

    @property
    def available(self) -> bool:
        """True if a warehouse is configured."""
        return bool(self._config.warehouse_id)

    def _connect_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "server_hostname": self._config.server_hostname,
            "http_path": self._config.http_path,
            "use_cloud_fetch": True,
        }
        if self._token_generator is not None:
            kwargs["access_token"] = generate_token(self._token_generator)
            return kwargs
        if self._sdk_config is None:
            self._sdk_config = self._config.sdk_config()
        kwargs["credentials_provider"] = sql_credentials_provider(self._sdk_config)
        return kwargs

    @contextmanager
    def connection(self) -> Iterator[Any]:
        """Open a warehouse connection."""
        sql = import_databricks_sql()
        with sql.connect(**self._connect_kwargs()) as conn:
            yield conn

    def fetch_arrow(self, query: str) -> pa.Table:
        """Run a query and return the full result as a pyarrow Table."""
        logger.debug("Warehouse query: %s", query)
        with self.connection() as conn, conn.cursor() as cursor:
            cursor.execute(query)
            return cursor.fetchall_arrow()

    def execute(self, statements: Sequence[str]) -> None:
        """Run statements sequentially on one connection; stops at the first failure."""
        if not statements:
            return
        with self.connection() as conn, conn.cursor() as cursor:
            for statement in statements:
                logger.debug("Warehouse statement: %s", statement)
                cursor.execute(statement)
