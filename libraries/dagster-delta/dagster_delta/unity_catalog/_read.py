"""Warehouse read path."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING

from dagster import InputContext
from dagster._core.storage.db_io_manager import TablePartitionDimension, TableSlice

try:
    from dagster._core.definitions.partitions.utils import TimeWindow
except ModuleNotFoundError:
    from dagster._core.definitions.time_window_partitions import TimeWindow

from dagster_delta._handler.utils import (
    SqlDialect,
    create_predicate,
    extract_date_format_from_partition_definition,
    partition_dimensions_to_dnf,
    primitive_column_types,
)
from dagster_delta._handler.utils.predicates import _string_literal
from dagster_delta.unity_catalog.errors import (
    UnityCatalogError,
    error_kind,
    not_found_or_not_visible,
    permission_denied,
)
from dagster_delta.unity_catalog.schema import (
    cast_to_delta_schema_best_effort,
    uc_columns_to_delta_schema_best_effort,
)
from dagster_delta.unity_catalog.sql import select_statement
from dagster_delta.unity_catalog.table import UcTable, quote_identifier

if TYPE_CHECKING:
    from collections.abc import Callable

    import pyarrow as pa

    from dagster_delta.unity_catalog.warehouse import SqlWarehouse

logger = logging.getLogger(__name__)


class PartitionFilterError(UnityCatalogError):
    """Partition filters could not be built from the table's column types."""


def string_partition_predicate(
    context: InputContext,
    partition_dimensions: Sequence[TablePartitionDimension],
) -> str | None:
    """Partition filter comparing partition keys as strings (dagster-unity-catalog-polars).

    Static partitions use the keys of the dimension. Time-window partitions use the asset's
    partition keys, which is only possible for single-dimension partitioning.
    """
    clauses = []
    for dimension in partition_dimensions:
        partitions = dimension.partitions
        if isinstance(partitions, TimeWindow) or (
            isinstance(partitions, list) and any(isinstance(p, TimeWindow) for p in partitions)
        ):
            if len(partition_dimensions) != 1:
                raise PartitionFilterError(
                    "String partition filters are not supported for multi-dimensional time-window "
                    f"partitions (column `{dimension.partition_expr}`).",
                )
            keys = list(context.asset_partition_keys)
        else:
            keys = [str(p) for p in partitions]
        keys = list(dict.fromkeys(keys))
        if not keys:
            continue
        column = quote_identifier(dimension.partition_expr)
        values = [_string_literal(k, SqlDialect.databricks) for k in keys]
        if len(values) == 1:
            clauses.append(f"{column} = {values[0]}")
        else:
            clauses.append(f"{column} IN ({', '.join(values)})")
    return " AND ".join(clauses) if clauses else None


def build_warehouse_query(
    context: InputContext,
    table_slice: TableSlice,
    table: UcTable,
    limit: int | None = None,
    string_partition_fallback: bool = False,
    default_predicate: str | None = None,
) -> str:
    """Databricks SQL query equivalent to the direct (delta-rs) read of `table_slice`.

    Partition filters are typed (``TIMESTAMP '...'``, ``DATE '...'``, integers) based on the
    Unity Catalog column types. If that is not possible (e.g. unsupported column type) and
    `string_partition_fallback` is set, partition keys are compared as strings instead.
    """
    definition_metadata = context.definition_metadata or {}
    predicate_expr = definition_metadata.get("predicate", default_predicate)
    version = definition_metadata.get("table_version")

    partition_predicate = None
    if table_slice.partition_dimensions:
        partition_predicate = _partition_predicate(
            context,
            table_slice.partition_dimensions,
            table,
            string_partition_fallback,
        )

    predicate = None
    if partition_predicate is not None and predicate_expr is not None:
        predicate = f"{partition_predicate} AND ({predicate_expr})"
    elif partition_predicate is not None:
        predicate = partition_predicate
    elif predicate_expr is not None:
        predicate = predicate_expr

    return select_statement(table.name, table_slice.columns, predicate, version, limit)


def _partition_predicate(
    context: InputContext,
    partition_dimensions: Sequence[TablePartitionDimension],
    table: UcTable,
    string_partition_fallback: bool,
) -> str | None:
    schema, _ = uc_columns_to_delta_schema_best_effort(table.columns)
    try:
        if schema is None:
            raise ValueError("no column types could be determined")
        partition_filters = partition_dimensions_to_dnf(
            partition_dimensions=partition_dimensions,
            table_schema=schema,
            date_format=extract_date_format_from_partition_definition(context),
        )
        if partition_filters is None:
            return None
        return create_predicate(
            partition_filters,
            dialect=SqlDialect.databricks,
            column_types=primitive_column_types(schema),
        )
    except (ValueError, TypeError, KeyError) as e:
        if not string_partition_fallback:
            raise PartitionFilterError(
                f"Cannot build typed partition filters for {table.name}: {e}. Set "
                "`string_partition_fallback=True` on the IO manager to compare partition keys "
                "as strings (dagster-unity-catalog-polars behaviour).",
            ) from e
        logger.warning(
            "Typed partition filters for %s failed (%s); comparing partition keys as strings.",
            table.name,
            e,
        )
        return string_partition_predicate(context, partition_dimensions)


def read_via_warehouse(
    warehouse: SqlWarehouse,
    query: str,
    table: UcTable,
    principal: Callable[[], str | None],
) -> pa.Table:
    """Run `query` and cast the result to the types delta-rs would return, where possible."""
    if not warehouse.available:
        raise UnityCatalogError(
            f"{table.name} must be read through a SQL warehouse, but no `warehouse_id` is configured.",
        )
    try:
        data = warehouse.fetch_arrow(query)
    except Exception as e:
        kind = error_kind(e)
        name = table.name
        if kind == "not_found":
            raise not_found_or_not_visible(
                name.full_name,
                name.catalog,
                name.schema,
                principal(),
                e,
            ) from e
        if kind == "permission":
            raise permission_denied("read", name.full_name, principal(), e) from e
        raise UnityCatalogError(f"Warehouse read of {name} failed: {e}") from e

    schema, _ = uc_columns_to_delta_schema_best_effort(table.columns)
    data, uncast = cast_to_delta_schema_best_effort(data, schema)
    if uncast:
        logger.warning(
            "Columns %s of %s could not be cast to their Delta types and are returned as the "
            "SQL warehouse delivered them.",
            uncast,
            table.name,
        )
    return data
