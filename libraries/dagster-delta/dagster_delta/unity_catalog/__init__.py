"""Unity Catalog support for dagster-delta (external tables only).

Install with ``pip install dagster-delta[unity-catalog]`` (and ``[polars]`` for Polars).
"""

from dagster_delta.unity_catalog._sync import SyncMetadataMode
from dagster_delta.unity_catalog.client import UnityCatalogClient
from dagster_delta.unity_catalog.config import DatabricksAuthType, DatabricksConfig
from dagster_delta.unity_catalog.errors import (
    DirectReadNotAllowedError,
    LocationNotCoveredError,
    TableNotFoundOrNotVisibleError,
    TableRegistrationError,
    UnityCatalogError,
    UnityCatalogPermissionError,
    UnsupportedTableError,
)
from dagster_delta.unity_catalog.io_manager import (
    BaseUnityCatalogIOManager,
    UnityCatalogPyarrowIOManager,
)
from dagster_delta.unity_catalog.location import (
    StorageLocation,
    is_location_covered,
    parse_location,
)
from dagster_delta.unity_catalog.schema import (
    UcColumn,
    UnsupportedUnityCatalogTypeError,
    cast_to_delta_schema,
    delta_schema_to_pyarrow,
    uc_column_types,
    uc_columns_to_delta_schema,
    uc_partition_columns,
)
from dagster_delta.unity_catalog.table import (
    ReadMode,
    ReadPath,
    UcTable,
    UcTableName,
    default_table_location,
    resolve_read_path,
    resolve_write_location,
)

__all__ = [
    "BaseUnityCatalogIOManager",
    "DatabricksAuthType",
    "DatabricksConfig",
    "DirectReadNotAllowedError",
    "LocationNotCoveredError",
    "ReadMode",
    "ReadPath",
    "StorageLocation",
    "SyncMetadataMode",
    "TableNotFoundOrNotVisibleError",
    "TableRegistrationError",
    "UcColumn",
    "UcTable",
    "UcTableName",
    "UnityCatalogClient",
    "UnityCatalogError",
    "UnityCatalogPermissionError",
    "UnityCatalogPyarrowIOManager",
    "UnsupportedTableError",
    "UnsupportedUnityCatalogTypeError",
    "cast_to_delta_schema",
    "default_table_location",
    "delta_schema_to_pyarrow",
    "is_location_covered",
    "parse_location",
    "resolve_read_path",
    "resolve_write_location",
    "uc_column_types",
    "uc_columns_to_delta_schema",
    "uc_partition_columns",
]

try:
    from dagster_delta.unity_catalog.polars import UnityCatalogPolarsIOManager  # noqa: F401

    __all__.append("UnityCatalogPolarsIOManager")
except ImportError as e:
    if "polars" not in str(e):
        raise
