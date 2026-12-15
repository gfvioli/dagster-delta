from collections.abc import Sequence
from typing import Any

try:
    import polars as pl
except ImportError as e:
    raise ImportError("Please install dagster-delta[polars,unity-catalog]") from e

from dagster import InputContext
from dagster._core.storage.db_io_manager import DbTypeHandler, TableSlice

from dagster_delta.io_manager.base import TableConnection
from dagster_delta.io_manager.polars import _DeltaLakePolarsTypeHandler
from dagster_delta.unity_catalog.io_manager import (
    BaseUnityCatalogIOManager,
    UnityCatalogTableConnection,
    _UnityCatalogArrowTypeHandler,
)
from dagster_delta.unity_catalog.table import ReadPath


class _UnityCatalogPolarsTypeHandler(_DeltaLakePolarsTypeHandler):
    def load_input(
        self,
        context: InputContext,
        table_slice: TableSlice,
        connection: TableConnection,
    ) -> Any:  # noqa: ANN401
        if (
            isinstance(connection, UnityCatalogTableConnection)
            and connection.read_path == ReadPath.warehouse
        ):
            df = pl.DataFrame(connection.read_via_warehouse())
            return df.lazy() if context.dagster_type.typing_type == pl.LazyFrame else df
        return super().load_input(context, table_slice, connection)


class UnityCatalogPolarsIOManager(BaseUnityCatalogIOManager):
    """Unity Catalog IO manager for Polars DataFrames / LazyFrames.

    Examples:
        .. code-block:: python

            from dagster import EnvVar
            from dagster_delta import AzureConfig
            from dagster_delta.unity_catalog import DatabricksConfig
            from dagster_delta.unity_catalog.polars import UnityCatalogPolarsIOManager

            io_manager = UnityCatalogPolarsIOManager(
                catalog="my_catalog",
                root_uri="abfss://lake@myaccount.dfs.core.windows.net/silver",
                storage_options=AzureConfig(account_name="myaccount", use_azure_cli=True),
                databricks=DatabricksConfig(
                    workspace_url="https://adb-123.azuredatabricks.net",
                    token=EnvVar("DATABRICKS_TOKEN"),
                    warehouse_id="abc123",
                ),
            )
    """

    @staticmethod
    def type_handlers() -> Sequence[DbTypeHandler]:  # noqa: D102
        return [_UnityCatalogPolarsTypeHandler(), _UnityCatalogArrowTypeHandler()]

    @staticmethod
    def default_load_type() -> type | None:  # noqa: D102
        return pl.DataFrame


__all__ = ["UnityCatalogPolarsIOManager"]
