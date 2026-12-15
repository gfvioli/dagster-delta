"""Post-write registration and metadata sync of external tables in Unity Catalog."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from deltalake import Schema

from dagster_delta.unity_catalog.errors import (
    TableRegistrationError,
    error_kind,
)
from dagster_delta.unity_catalog.location import parse_location
from dagster_delta.unity_catalog.schema import delta_schema_to_pyarrow
from dagster_delta.unity_catalog.sql import (
    add_primary_key_statement,
    column_comment_statement,
    comment_on_table_statement,
    create_external_table_statement,
    drop_primary_key_statement,
    set_not_null_statement,
    sync_metadata_statement,
)
from dagster_delta.unity_catalog.table import UcTable, UcTableName

if TYPE_CHECKING:
    from collections.abc import Callable

    from dagster_delta.unity_catalog.client import UnityCatalogClient
    from dagster_delta.unity_catalog.warehouse import SqlWarehouse

logger = logging.getLogger(__name__)


class SyncMetadataMode(StrEnum):
    """When to run ``REPAIR TABLE ... SYNC METADATA`` after writing an existing table.

    - ``on_change``: only when the written schema differs from what Unity Catalog reports.
    - ``always``: after every write.
    - ``never``: never.
    """

    on_change = "on_change"
    always = "always"
    never = "never"


@dataclass(frozen=True)
class SyncOptions:
    """IO manager settings that control the post-write step."""

    register_tables: bool = True
    sync_metadata: SyncMetadataMode = SyncMetadataMode.on_change
    manage_comments: bool = True
    manage_primary_keys: bool = True


@dataclass(frozen=True)
class MetadataSpec:
    """Desired Unity Catalog metadata, derived from the asset definition.

    ``None`` / empty means "not managed": existing Unity Catalog values are left untouched.
    """

    table_comment: str | None = None
    column_comments: Mapping[str, str] = field(default_factory=dict)
    primary_key: tuple[str, ...] | None = None
    primary_key_name: str | None = None


@dataclass
class SyncResult:
    """What the post-write step did."""

    registered: bool = False
    synced_metadata: bool = False
    statements: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    table: UcTable | None = None


def schema_differs(table: UcTable, written: Schema) -> bool:
    """True if column names/order/types differ between Unity Catalog and the Delta log."""
    try:
        uc = delta_schema_to_pyarrow(table.delta_schema())
    except Exception:
        return True
    ours = delta_schema_to_pyarrow(written)
    return [(f.name, f.type) for f in uc] != [(f.name, f.type) for f in ours]


def same_location(a: str | None, b: str, azure_account_name: str | None) -> bool:  # noqa: D103
    if a is None:
        return False
    try:
        return parse_location(a, azure_account_name) == parse_location(b, azure_account_name)
    except ValueError:
        return a.rstrip("/") == b.rstrip("/")


def metadata_statements(
    table: UcTable,
    spec: MetadataSpec,
    options: SyncOptions,
) -> tuple[list[str], list[str]]:
    """Statements needed to bring Unity Catalog metadata in line with `spec`.

    Returns:
        (statements, warnings)
    """
    statements: list[str] = []
    warnings: list[str] = []
    name = table.name
    columns = {c.name: c for c in table.columns}

    if options.manage_comments:
        if spec.table_comment is not None and spec.table_comment != (table.comment or None):
            statements.append(comment_on_table_statement(name, spec.table_comment))
        for column, comment in spec.column_comments.items():
            if column not in columns:
                warnings.append(f"Column `{column}` has a description but is not in {name}.")
                continue
            if (columns[column].comment or "") != comment:
                statements.append(column_comment_statement(name, column, comment))

    if options.manage_primary_keys and spec.primary_key is not None:
        wanted = tuple(spec.primary_key)
        missing = [c for c in wanted if c not in columns]
        if missing:
            warnings.append(
                f"Primary key columns {missing} are not in {name}; primary key not set."
            )
        elif wanted != (table.primary_key or ()):
            if table.primary_key:
                statements.append(drop_primary_key_statement(name))
            statements.extend(
                set_not_null_statement(name, c) for c in wanted if columns[c].nullable
            )
            constraint = spec.primary_key_name or table.primary_key_name or f"{name.table}_pk"
            statements.append(add_primary_key_statement(name, constraint, wanted))

    return statements, warnings


def _run(
    warehouse: SqlWarehouse,
    statements: Sequence[str],
    name: UcTableName,
    location: str,
    principal: Callable[[], str | None],
    action: str,
) -> None:
    try:
        warehouse.execute(statements)
    except Exception as e:
        who = principal() or "the authenticated principal"
        hint = ""
        if error_kind(e) == "permission":
            hint = (
                f" '{who}' may be missing privileges: CREATE TABLE and USE SCHEMA on "
                f"`{name.catalog}.{name.schema}`, CREATE EXTERNAL TABLE on the external location "
                "covering the data, and ownership/MODIFY on the table for ALTER statements."
            )
        raise TableRegistrationError(
            f"The data was written to {location}, but {action} for {name} failed.{hint} "
            f"Original error: {e}",
        ) from e


def post_write_sync(
    *,
    client: UnityCatalogClient,
    warehouse: SqlWarehouse,
    name: UcTableName,
    existing: UcTable | None,
    location: str,
    written_schema: Schema,
    spec: MetadataSpec,
    options: SyncOptions,
    azure_account_name: str | None,
) -> SyncResult:
    """Register (new tables) and sync metadata (existing tables) after a successful write."""
    result = SyncResult()
    principal = client.principal

    if existing is None:
        if not options.register_tables:
            result.skipped.append("register_tables is disabled; table was not registered.")
            return result
        if not warehouse.available:
            raise TableRegistrationError(
                f"The data was written to {location}, but {name} cannot be registered in Unity "
                "Catalog because no `warehouse_id` is configured.",
            )
        register_location = parse_location(location, azure_account_name).to_uri()
        statement = create_external_table_statement(name, register_location)
        _run(warehouse, [statement], name, location, principal, "registering the table")
        result.statements.append(statement)
        result.registered = True

        table = client.get_table(name)
        if table is None:
            raise TableRegistrationError(
                f"{name} was registered but is not visible to the authenticated principal.",
            )
        if not same_location(table.storage_location, location, azure_account_name):
            raise TableRegistrationError(
                f"{name} already exists in Unity Catalog at {table.storage_location}, but it was "
                f"not visible before the write, so the data was written to {location}. Grant the "
                "principal access to the existing table (or remove it) and re-run.",
            )
    else:
        table = existing
        if options.sync_metadata == SyncMetadataMode.always or (
            options.sync_metadata == SyncMetadataMode.on_change
            and schema_differs(existing, written_schema)
        ):
            if warehouse.available:
                statement = sync_metadata_statement(name)
                _run(warehouse, [statement], name, location, principal, "syncing metadata")
                result.statements.append(statement)
                result.synced_metadata = True
                table = client.get_table(name) or table
            else:
                result.skipped.append("No `warehouse_id` configured; metadata was not synced.")

    statements, warnings = metadata_statements(table, spec, options)
    result.skipped.extend(warnings)
    if statements:
        if warehouse.available:
            _run(warehouse, statements, name, location, principal, "updating table metadata")
            result.statements.extend(statements)
            table = client.get_table(name) or table
        else:
            result.skipped.append(
                f"No `warehouse_id` configured; {len(statements)} metadata statement(s) skipped.",
            )
    for message in result.skipped:
        logger.warning(message)
    result.table = table
    return result


def metadata_spec_from_definition(
    definition_metadata: Mapping[str, Any],
    asset_description: str | None,
) -> MetadataSpec:
    """Build the desired Unity Catalog metadata from asset definition metadata.

    - ``table_comment`` metadata, else the asset description -> table comment
    - ``dagster/column_schema`` column descriptions -> column comments
    - ``primary_key`` (list of columns) and optional ``primary_key_name`` -> primary key
    """

    def _value(key: str) -> Any:  # noqa: ANN401
        value = definition_metadata.get(key)
        return getattr(value, "value", value)

    table_comment = _value("table_comment") or asset_description or None

    column_comments: dict[str, str] = {}
    column_schema = _value("dagster/column_schema")
    columns = getattr(column_schema, "columns", None) or []
    for column in columns:
        if getattr(column, "description", None):
            column_comments[column.name] = column.description

    primary_key = _value("primary_key")
    if isinstance(primary_key, str):
        primary_key = [primary_key]
    primary_key_name = _value("primary_key_name")

    return MetadataSpec(
        table_comment=table_comment,
        column_comments=column_comments,
        primary_key=tuple(primary_key) if primary_key else None,
        primary_key_name=str(primary_key_name) if primary_key_name else None,
    )
