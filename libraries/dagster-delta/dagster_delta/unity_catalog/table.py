"""Unity Catalog table model and the rules for how a table may be read or written."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from deltalake import Schema

from dagster_delta.unity_catalog.errors import (
    DirectReadNotAllowedError,
    LocationNotCoveredError,
    UnsupportedTableError,
)
from dagster_delta.unity_catalog.location import is_location_covered
from dagster_delta.unity_catalog.schema import UcColumn, uc_columns_to_delta_schema


class ReadMode(StrEnum):
    """How the Unity Catalog IO manager reads tables.

    - ``auto``: read from storage with the configured credentials when the table allows it,
      otherwise through the SQL warehouse.
    - ``direct``: always read from storage; fail if the table cannot be read that way.
    - ``warehouse``: always read through the SQL warehouse.
    """

    auto = "auto"
    direct = "direct"
    warehouse = "warehouse"


class ReadPath(StrEnum):
    """The path actually used to read a table."""

    direct = "direct"
    warehouse = "warehouse"


@dataclass(frozen=True)
class UcTableName:
    """Three-level Unity Catalog name."""

    catalog: str
    schema: str
    table: str

    def __post_init__(self):  # noqa: D105
        for part, value in (
            ("catalog", self.catalog),
            ("schema", self.schema),
            ("table", self.table),
        ):
            if not value:
                raise ValueError(f"Unity Catalog {part} name must not be empty.")

    @property
    def full_name(self) -> str:
        """``catalog.schema.table`` (unquoted, as used by the REST API)."""
        return f"{self.catalog}.{self.schema}.{self.table}"

    @property
    def quoted(self) -> str:
        """Backtick-quoted name, safe to embed in Databricks SQL."""
        return ".".join(quote_identifier(p) for p in (self.catalog, self.schema, self.table))

    def __str__(self) -> str:  # noqa: D105
        return self.full_name


def quote_identifier(identifier: str) -> str:
    """Backtick-quote a Databricks SQL identifier."""
    return "`" + identifier.replace("`", "``") + "`"


@dataclass(frozen=True)
class UcTable:
    """Minimal, SDK-independent view of a Unity Catalog table (`TableInfo`)."""

    name: UcTableName
    table_type: str  # EXTERNAL, MANAGED, VIEW, ...
    data_source_format: str | None
    storage_location: str | None
    columns: tuple[UcColumn, ...] = ()
    properties: Mapping[str, str] = field(default_factory=dict)
    comment: str | None = None
    has_row_filter: bool = False
    primary_key_name: str | None = None
    primary_key: tuple[str, ...] | None = None

    @classmethod
    def from_sdk(cls, info: Any) -> UcTable:  # noqa: ANN401
        """Build from a ``databricks.sdk.service.catalog.TableInfo``."""
        pk = next(
            (
                c.primary_key_constraint
                for c in (info.table_constraints or [])
                if c.primary_key_constraint is not None
            ),
            None,
        )
        return cls(
            name=UcTableName(info.catalog_name, info.schema_name, info.name),
            table_type=_enum_value(info.table_type) or "",
            data_source_format=_enum_value(info.data_source_format),
            storage_location=info.storage_location,
            columns=tuple(UcColumn.from_sdk(c) for c in (info.columns or [])),
            properties=dict(info.properties or {}),
            comment=info.comment,
            has_row_filter=info.row_filter is not None,
            primary_key_name=pk.name if pk else None,
            primary_key=tuple(pk.child_columns) if pk else None,
        )

    @classmethod
    def from_dict(cls, info: Mapping[str, Any]) -> UcTable:
        """Build from a Unity Catalog REST API table dict."""
        pk = next(
            (
                c["primary_key_constraint"]
                for c in (info.get("table_constraints") or [])
                if c.get("primary_key_constraint")
            ),
            None,
        )
        return cls(
            name=UcTableName(info["catalog_name"], info["schema_name"], info["name"]),
            table_type=info.get("table_type", ""),
            data_source_format=info.get("data_source_format"),
            storage_location=info.get("storage_location"),
            columns=tuple(UcColumn.from_dict(c) for c in info.get("columns") or []),
            properties=dict(info.get("properties") or {}),
            comment=info.get("comment"),
            has_row_filter=info.get("row_filter") is not None,
            primary_key_name=pk["name"] if pk else None,
            primary_key=tuple(pk["child_columns"]) if pk else None,
        )

    @property
    def is_external(self) -> bool:  # noqa: D102
        return self.table_type.upper() == "EXTERNAL"

    @property
    def is_delta(self) -> bool:  # noqa: D102
        return (self.data_source_format or "").upper() == "DELTA"

    @property
    def masked_columns(self) -> list[str]:  # noqa: D102
        return [c.name for c in self.columns if c.has_mask]

    def delta_schema(self) -> Schema:
        """Delta schema derived from the Unity Catalog column metadata."""
        return uc_columns_to_delta_schema(self.columns)

    def direct_read_blockers(
        self,
        allowed_prefixes: Iterable[str],
        azure_account_name: str | None = None,
    ) -> list[str]:
        """Reasons this table cannot be read straight from storage (empty if it can)."""
        reasons = []
        if not self.is_external:
            reasons.append(f"table type is {self.table_type or 'unknown'}, not EXTERNAL")
        if not self.is_delta:
            reasons.append(
                f"data source format is {self.data_source_format or 'unknown'}, not DELTA"
            )
        if self.has_row_filter:
            reasons.append("table has a row filter")
        if self.masked_columns:
            reasons.append(f"columns {self.masked_columns} have column masks")
        if not self.storage_location:
            reasons.append("table has no storage location")
        elif not is_location_covered(self.storage_location, allowed_prefixes, azure_account_name):
            reasons.append(
                f"storage location {self.storage_location} is not under any configured "
                "direct-read location",
            )
        return reasons


def _enum_value(value: Any) -> str | None:  # noqa: ANN401
    if value is None:
        return None
    return str(getattr(value, "value", value))


def resolve_read_path(
    table: UcTable,
    read_mode: ReadMode | str,
    allowed_prefixes: Iterable[str],
    azure_account_name: str | None = None,
) -> tuple[ReadPath, list[str]]:
    """Decide how to read `table`.

    Returns:
        The read path and, when it is the warehouse, the reasons a direct read was not used.

    Raises:
        DirectReadNotAllowedError: `read_mode` is ``direct`` but the table cannot be read
            from storage (e.g. managed table, row filter, column masks, location not covered).
    """
    read_mode = ReadMode(read_mode)
    if read_mode == ReadMode.warehouse:
        return ReadPath.warehouse, ["read_mode is 'warehouse'"]

    blockers = table.direct_read_blockers(allowed_prefixes, azure_account_name)
    if not blockers:
        return ReadPath.direct, []
    if read_mode == ReadMode.direct:
        raise DirectReadNotAllowedError(
            f"Cannot read {table.name} directly from storage: {'; '.join(blockers)}. "
            "Use read_mode='auto' or 'warehouse' to read it through the SQL warehouse.",
        )
    return ReadPath.warehouse, blockers


def default_table_location(root_uri: str, schema: str | None, table: str) -> str:
    """Location for new tables; same `root_uri/schema/table` convention as `DeltaLakeIOManager`."""
    root_uri = root_uri.rstrip("/")
    return f"{root_uri}/{schema}/{table}" if schema else f"{root_uri}/{table}"


def resolve_write_location(
    existing: UcTable | None,
    new_table_location: str,
    allowed_prefixes: Iterable[str],
    azure_account_name: str | None = None,
) -> str:
    """Decide where to write a table.

    Existing tables are written at the location Unity Catalog reports, so data and catalog
    cannot drift apart. New tables are written at `new_table_location`.

    Raises:
        UnsupportedTableError: The table exists but is not an external Delta table.
        LocationNotCoveredError: The target location is not covered by our storage credentials.
    """
    allowed_prefixes = list(allowed_prefixes)
    if existing is None:
        location = new_table_location
    else:
        if not existing.is_external:
            raise UnsupportedTableError(
                f"{existing.name} is a {existing.table_type or 'unknown'} table. Only Unity Catalog "
                "EXTERNAL Delta tables can be written by dagster-delta; managed tables, views and "
                "other table types are read-only.",
            )
        if not existing.is_delta:
            raise UnsupportedTableError(
                f"{existing.name} has data source format {existing.data_source_format or 'unknown'}; "
                "only DELTA tables can be written.",
            )
        if not existing.storage_location:
            raise UnsupportedTableError(f"{existing.name} has no storage location.")
        location = existing.storage_location

    if not is_location_covered(location, allowed_prefixes, azure_account_name):
        raise LocationNotCoveredError(
            f"Cannot write to {location}: it is not under the configured storage root(s) "
            f"{allowed_prefixes}, so the configured storage credentials may not cover it.",
        )
    return location
