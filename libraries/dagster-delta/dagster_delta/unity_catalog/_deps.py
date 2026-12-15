from types import ModuleType

_INSTALL_HINT = "pip install 'dagster-delta[unity-catalog]'"


def import_databricks_sdk() -> ModuleType:
    """Import ``databricks.sdk`` with an actionable error if the extra is missing."""
    try:
        import databricks.sdk
    except ImportError as e:
        raise ImportError(
            f"Unity Catalog support requires extra dependencies: {_INSTALL_HINT}",
        ) from e
    return databricks.sdk


def import_databricks_sql() -> ModuleType:
    """Import ``databricks.sql`` with an actionable error if the extra is missing."""
    try:
        import databricks.sql
    except ImportError as e:
        raise ImportError(
            f"Unity Catalog SQL warehouse support requires extra dependencies: {_INSTALL_HINT}",
        ) from e
    return databricks.sql
