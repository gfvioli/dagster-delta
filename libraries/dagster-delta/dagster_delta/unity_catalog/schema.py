"""Unity Catalog column metadata -> Delta / Arrow schema conversion.

Unity Catalog exposes column types in a few shapes (``type_json``, ``type_name`` +
precision/scale, ``type_text``). ``type_json`` is a Spark ``StructField`` JSON document, which
is the same format Delta uses in its transaction log, so it is used as the primary source and
parsed directly with :meth:`deltalake.Schema.from_json`. ``type_name`` is a fallback for
primitive columns when ``type_json`` is missing.

This module deliberately has no dependency on ``databricks-sdk``: columns can be built from SDK
``ColumnInfo`` objects or from raw REST API dicts.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from deltalake import Schema

from dagster_delta._handler.utils.dnf import primitive_column_types

if TYPE_CHECKING:
    import pyarrow as pa


logger = logging.getLogger(__name__)


class UnsupportedUnityCatalogTypeError(ValueError):
    """Raised when a Unity Catalog column type cannot be mapped to a Delta type."""


# Unity Catalog `ColumnTypeName` -> Delta primitive type name.
_UC_TYPE_NAME_TO_DELTA: dict[str, str] = {
    "BOOLEAN": "boolean",
    "BYTE": "byte",
    "SHORT": "short",
    "INT": "integer",
    "LONG": "long",
    "FLOAT": "float",
    "DOUBLE": "double",
    "DATE": "date",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP_NTZ": "timestamp_ntz",
    "STRING": "string",
    "CHAR": "string",
    "BINARY": "binary",
    "VARIANT": "variant",
}

# Spark represents CHAR(n)/VARCHAR(n) as strings; Delta only knows `string`.
_CHAR_VARCHAR_RE = re.compile(r"^\s*(var)?char\s*\(\s*\d+\s*\)\s*$", re.IGNORECASE)


@dataclass(frozen=True)
class UcColumn:
    """Minimal, SDK-independent view of a Unity Catalog column (`ColumnInfo`)."""

    name: str
    type_json: str | None = None
    type_name: str | None = None
    type_text: str | None = None
    type_precision: int | None = None
    type_scale: int | None = None
    nullable: bool = True
    position: int | None = None
    partition_index: int | None = None
    comment: str | None = None
    has_mask: bool = False

    @classmethod
    def from_sdk(cls, column: Any) -> UcColumn:  # noqa: ANN401
        """Build from a ``databricks.sdk.service.catalog.ColumnInfo``."""
        type_name = getattr(column, "type_name", None)
        if type_name is not None:
            type_name = getattr(type_name, "value", type_name)
        nullable = getattr(column, "nullable", None)
        return cls(
            name=column.name,
            type_json=getattr(column, "type_json", None),
            type_name=type_name,
            type_text=getattr(column, "type_text", None),
            type_precision=getattr(column, "type_precision", None),
            type_scale=getattr(column, "type_scale", None),
            nullable=True if nullable is None else bool(nullable),
            position=getattr(column, "position", None),
            partition_index=getattr(column, "partition_index", None),
            comment=getattr(column, "comment", None),
            has_mask=getattr(column, "mask", None) is not None,
        )

    @classmethod
    def from_dict(cls, column: Mapping[str, Any]) -> UcColumn:
        """Build from a Unity Catalog REST API column dict."""
        nullable = column.get("nullable")
        return cls(
            name=column["name"],
            type_json=column.get("type_json"),
            type_name=column.get("type_name"),
            type_text=column.get("type_text"),
            type_precision=column.get("type_precision"),
            type_scale=column.get("type_scale"),
            nullable=True if nullable is None else bool(nullable),
            position=column.get("position"),
            partition_index=column.get("partition_index"),
            comment=column.get("comment"),
            has_mask=column.get("mask") is not None,
        )


def _normalize_type(data_type: Any) -> Any:  # noqa: ANN401
    """Recursively rewrite Spark-only types (char/varchar) into Delta types."""
    if isinstance(data_type, str):
        return "string" if _CHAR_VARCHAR_RE.match(data_type) else data_type
    if isinstance(data_type, dict):
        kind = data_type.get("type")
        if kind == "struct":
            return {
                **data_type,
                "fields": [
                    {**field, "type": _normalize_type(field["type"])}
                    for field in data_type.get("fields", [])
                ],
            }
        if kind == "array":
            return {**data_type, "elementType": _normalize_type(data_type["elementType"])}
        if kind == "map":
            return {
                **data_type,
                "keyType": _normalize_type(data_type["keyType"]),
                "valueType": _normalize_type(data_type["valueType"]),
            }
    return data_type


def _type_from_type_name(column: UcColumn) -> str:
    type_name = (column.type_name or "").upper()
    if type_name == "DECIMAL":
        if column.type_precision is None or column.type_scale is None:
            raise UnsupportedUnityCatalogTypeError(
                f"Column `{column.name}` is DECIMAL but has no precision/scale.",
            )
        return f"decimal({column.type_precision},{column.type_scale})"
    if type_name in _UC_TYPE_NAME_TO_DELTA:
        return _UC_TYPE_NAME_TO_DELTA[type_name]
    raise UnsupportedUnityCatalogTypeError(
        f"Column `{column.name}` has type {column.type_name or column.type_text!r}, which cannot "
        "be mapped to a Delta type without `type_json`.",
    )


def _column_to_field_json(column: UcColumn) -> dict[str, Any]:
    if column.type_json:
        field = json.loads(column.type_json)
        field.setdefault("name", column.name)
        field.setdefault("nullable", column.nullable)
        field.setdefault("metadata", {})
    else:
        field = {
            "name": column.name,
            "type": _type_from_type_name(column),
            "nullable": column.nullable,
            "metadata": {},
        }
    field["type"] = _normalize_type(field["type"])
    return field


def _ordered(columns: Iterable[UcColumn]) -> list[UcColumn]:
    columns = list(columns)
    if all(c.position is not None for c in columns):
        return sorted(columns, key=lambda c: c.position)  # type: ignore[arg-type, return-value]
    return columns


def uc_columns_to_delta_schema(columns: Iterable[UcColumn]) -> Schema:
    """Convert Unity Catalog columns to a Delta schema, in table column order."""
    ordered = _ordered(columns)
    if not ordered:
        raise ValueError("Unity Catalog table has no columns.")
    fields = [_column_to_field_json(c) for c in ordered]
    try:
        return Schema.from_json(json.dumps({"type": "struct", "fields": fields}))
    except Exception as e:
        raise UnsupportedUnityCatalogTypeError(
            f"Could not convert Unity Catalog columns to a Delta schema: {e}",
        ) from e


def uc_column_types(columns: Iterable[UcColumn]) -> dict[str, str]:
    """Delta primitive type name per top-level column, for `create_predicate(column_types=...)`."""
    return primitive_column_types(uc_columns_to_delta_schema(columns))


def uc_partition_columns(columns: Iterable[UcColumn]) -> list[str]:
    """Partition column names in partition order."""
    partitioned = [c for c in columns if c.partition_index is not None]
    return [c.name for c in sorted(partitioned, key=lambda c: c.partition_index)]  # type: ignore[arg-type, return-value]


def delta_schema_to_pyarrow(
    schema: Schema,
    columns: Sequence[str] | None = None,
) -> pa.Schema:
    """Arrow schema delta-rs uses for `schema`, optionally restricted to `columns` (in that order)."""
    import pyarrow as pa

    arrow_schema = pa.schema(schema.to_arrow())
    if columns is None:
        return arrow_schema
    missing = [c for c in columns if arrow_schema.get_field_index(c) == -1]
    if missing:
        raise ValueError(f"Columns {missing} are not part of the table schema.")
    return pa.schema([arrow_schema.field(c) for c in columns])


def cast_to_delta_schema(
    data: pa.Table,
    schema: Schema,
) -> pa.Table:
    """Cast a (SQL warehouse) Arrow result to the types delta-rs would return for the same table.

    Only the columns present in `data` are cast, in `data`'s order. This makes the warehouse read
    path produce the same Polars dtypes as the direct delta-rs read path (e.g. ``Etc/UTC`` vs
    ``UTC`` time zones, int widths, decimal precision).
    """
    import pyarrow as pa

    target = delta_schema_to_pyarrow(schema, data.column_names)
    arrays = []
    for name, field in zip(data.column_names, target, strict=True):
        column = data.column(name)
        if not column.type.equals(field.type):
            try:
                column = column.cast(field.type)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as e:
                raise TypeError(
                    f"Cannot cast column `{name}` from {column.type} to {field.type}: {e}",
                ) from e
        arrays.append(column)
    # Keep the result nullable: nullability is enforced on write, not on read.
    return pa.Table.from_arrays(
        arrays,
        schema=pa.schema([f.with_nullable(True) for f in target]),
    )


def uc_columns_to_delta_schema_best_effort(
    columns: Iterable[UcColumn],
) -> tuple[Schema | None, list[str]]:
    """Like `uc_columns_to_delta_schema`, but skips columns whose type cannot be mapped.

    Returns:
        The schema of the mappable columns (None if there are none) and the skipped column names.
    """
    ordered = _ordered(columns)
    try:
        schema = uc_columns_to_delta_schema(ordered)
        schema.to_arrow()
        return schema, []
    except Exception:  # noqa: S110
        pass
    fields: list[dict[str, Any]] = []
    skipped: list[str] = []
    for column in ordered:
        try:
            field = _column_to_field_json(column)
            Schema.from_json(json.dumps({"type": "struct", "fields": [field]})).to_arrow()
        except Exception:
            skipped.append(column.name)
            continue
        fields.append(field)
    if not fields:
        return None, skipped
    return Schema.from_json(json.dumps({"type": "struct", "fields": fields})), skipped


def cast_to_delta_schema_best_effort(
    data: pa.Table,
    schema: Schema | None,
) -> tuple[pa.Table, list[str]]:
    """Cast what can be cast to the types delta-rs would return; leave other columns as-is.

    Returns:
        The (partially) cast table and the names of the columns that were left uncast.
    """
    import pyarrow as pa

    target = {} if schema is None else {f.name: f.type for f in pa.schema(schema.to_arrow())}
    arrays = []
    fields = []
    uncast: list[str] = []
    for name in data.column_names:
        column = data.column(name)
        target_type = target.get(name)
        if target_type is not None and not column.type.equals(target_type):
            try:
                column = column.cast(target_type)
            except (pa.ArrowInvalid, pa.ArrowNotImplementedError, pa.ArrowTypeError):
                target_type = None
        if target_type is None:
            uncast.append(name)
        arrays.append(column)
        fields.append(pa.field(name, column.type, nullable=True))
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields)), uncast
