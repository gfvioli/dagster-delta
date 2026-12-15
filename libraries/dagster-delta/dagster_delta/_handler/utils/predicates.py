from collections.abc import Mapping
from datetime import UTC, date, datetime
from enum import StrEnum

from deltalake.table import FilterLiteralType

from dagster_delta.io_manager.base import (
    DELTA_DATE_FORMAT,
    DELTA_DATETIME_FORMAT,
)


class SqlDialect(StrEnum):
    """SQL dialect a predicate is rendered for.

    - ``datafusion``: delta-rs / DataFusion (``QueryBuilder``, ``write_deltalake(predicate=...)``, merges).
      Datetime values are rendered as plain string literals that are implicitly cast.
    - ``databricks``: Databricks SQL (SQL warehouse). Datetime values are rendered as typed
      literals so the result does not depend on the warehouse session time zone.
    """

    datafusion = "datafusion"
    databricks = "databricks"


_DATABRICKS_TIMESTAMP_TYPES = frozenset({"timestamp", "timestamp_ntz", "date"})


def _string_literal(value: str, dialect: SqlDialect) -> str:
    """String literal for `dialect`.

    DataFusion escapes quotes by doubling them. Databricks (Spark) SQL uses backslash escapes:
    there, ``'a''b'`` is two adjacent literals that are concatenated to ``ab``.
    """
    if dialect == SqlDialect.databricks:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return "'" + value.replace("'", "''") + "'"


def _to_sql_tuple(values: list[str], dialect: SqlDialect = SqlDialect.datafusion) -> str:
    return f"({', '.join(_string_literal(v, dialect) for v in values)})"


def _render_datafusion_datetime(value: date) -> str:
    if isinstance(value, datetime):
        return f"'{value.strftime(DELTA_DATETIME_FORMAT)}'"
    return f"'{value.strftime(DELTA_DATE_FORMAT)}'"


def _render_databricks_datetime(value: date, column: str, column_type: str | None) -> str:
    """Render a date/datetime as a Databricks SQL typed literal.

    `partition_dimensions_to_dnf` already normalizes `timestamp` bounds to naive UTC and
    `timestamp_ntz` bounds to naive wall-clock time, but the tuples no longer carry the
    column type. Databricks interprets untyped/zone-less `TIMESTAMP` strings in the session
    time zone, so the column type is required to render an unambiguous literal.
    """
    if column_type not in _DATABRICKS_TIMESTAMP_TYPES:
        raise ValueError(
            f"Cannot render datetime value for column `{column}` in the Databricks dialect "
            f"without its column type (got {column_type!r}). Pass `column_types` with one of "
            f"{sorted(_DATABRICKS_TIMESTAMP_TYPES)}.",
        )

    if column_type == "date":
        if isinstance(value, datetime):
            value = value.date()
        return f"DATE '{value.strftime(DELTA_DATE_FORMAT)}'"

    if not isinstance(value, datetime):
        value = datetime(value.year, value.month, value.day)  # noqa: DTZ001

    if column_type == "timestamp_ntz":
        return f"TIMESTAMP_NTZ '{value.replace(tzinfo=None).strftime(DELTA_DATETIME_FORMAT)}'"

    # timestamp (with local time zone): naive values are UTC by DNF convention.
    if value.tzinfo is not None:
        value = value.astimezone(UTC)
    return f"TIMESTAMP '{value.replace(tzinfo=None).strftime(DELTA_DATETIME_FORMAT)}+00:00'"


def create_predicate(
    partition_filters: list[FilterLiteralType] | None = None,
    predicate_filters: str | None = None,
    target_alias: str | None = None,
    dialect: SqlDialect = SqlDialect.datafusion,
    column_types: Mapping[str, str] | None = None,
) -> str:
    """Render DNF partition filters (and an optional user predicate) to a SQL predicate.

    Args:
        partition_filters: DNF filters as produced by `partition_dimensions_to_dnf`.
        predicate_filters: Free-form user predicate, appended (parenthesized) as-is.
        target_alias: Optional table alias prefixed to partition columns (merges).
        dialect: SQL dialect to render for. Defaults to DataFusion (delta-rs).
        column_types: Delta primitive type name per column (e.g. ``"timestamp"``,
            ``"timestamp_ntz"``, ``"date"``). Required for datetime values when rendering
            for the Databricks dialect; ignored for DataFusion.
    """
    dialect = SqlDialect(dialect)
    column_types = column_types or {}
    partition_predicates = []

    if partition_filters is not None:
        for part_filter in partition_filters:
            column_name = part_filter[0]
            column = (
                f"{target_alias}.`{column_name}`"
                if target_alias is not None
                else f"`{column_name}`"
            )
            value = part_filter[2]
            if isinstance(value, bool):
                value = str(value).upper() if dialect == SqlDialect.databricks else str(value)
            elif isinstance(value, (int, float)):
                value = str(value)
            elif isinstance(value, str):
                value = _string_literal(value, dialect)
            elif isinstance(value, list):
                if all(isinstance(v, str) for v in value):
                    value = _to_sql_tuple(value, dialect)  # type: ignore[arg-type]
                else:
                    value = f"({', '.join(str(v) for v in value)})"
            elif isinstance(value, date):  # also matches datetime
                if dialect == SqlDialect.databricks:
                    value = _render_databricks_datetime(
                        value,
                        column_name,
                        column_types.get(column_name),
                    )
                else:
                    value = _render_datafusion_datetime(value)
            partition_predicates.append(f"{column} {part_filter[1]} {value}")
    if predicate_filters is not None:
        if partition_predicates:
            # Parenthesize user predicate when combined with partition filters so OR
            # expressions cannot alter SQL operator precedence and bypass partition pruning.
            partition_predicates.append(f"({predicate_filters})")
        else:
            partition_predicates.append(predicate_filters)

    return " AND ".join(partition_predicates)
