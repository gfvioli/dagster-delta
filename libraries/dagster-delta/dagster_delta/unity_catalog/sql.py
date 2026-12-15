"""Databricks SQL statement builders (pure functions, no I/O)."""

from __future__ import annotations

from collections.abc import Sequence

from dagster_delta.unity_catalog.table import UcTableName, quote_identifier


def string_literal(value: str) -> str:
    """Databricks SQL string literal (backslash-escaped)."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def select_statement(
    name: UcTableName,
    columns: Sequence[str] | None = None,
    predicate: str | None = None,
    version: int | None = None,
    limit: int | None = None,
) -> str:
    """``SELECT`` used by the warehouse read path."""
    col_select = ", ".join(quote_identifier(c) for c in columns) if columns else "*"
    query = f"SELECT {col_select} FROM {name.quoted}"
    if version is not None:
        query += f" VERSION AS OF {int(version)}"
    if predicate:
        query += f" WHERE {predicate}"
    if limit is not None:
        query += f" LIMIT {int(limit)}"
    return query


def create_external_table_statement(name: UcTableName, location: str) -> str:
    """Register an existing Delta table location; the schema is read from the Delta log."""
    if any(ch in location for ch in ("'", "\\", "\n", "\r")):
        raise ValueError(
            f"Refusing to register a location containing quotes or escapes: {location!r}"
        )
    return f"CREATE TABLE IF NOT EXISTS {name.quoted} USING DELTA LOCATION '{location}'"


def sync_metadata_statement(name: UcTableName) -> str:
    """Refresh Unity Catalog metadata from the Delta log."""
    return f"REPAIR TABLE {name.quoted} SYNC METADATA"


def comment_on_table_statement(name: UcTableName, comment: str | None) -> str:  # noqa: D103
    value = string_literal(comment) if comment else "NULL"
    return f"COMMENT ON TABLE {name.quoted} IS {value}"


def column_comment_statement(name: UcTableName, column: str, comment: str | None) -> str:  # noqa: D103
    return (
        f"ALTER TABLE {name.quoted} ALTER COLUMN {quote_identifier(column)} "
        f"COMMENT {string_literal(comment or '')}"
    )


def set_not_null_statement(name: UcTableName, column: str) -> str:  # noqa: D103
    return f"ALTER TABLE {name.quoted} ALTER COLUMN {quote_identifier(column)} SET NOT NULL"


def drop_primary_key_statement(name: UcTableName) -> str:  # noqa: D103
    return f"ALTER TABLE {name.quoted} DROP PRIMARY KEY IF EXISTS"


def add_primary_key_statement(  # noqa: D103
    name: UcTableName,
    constraint_name: str,
    columns: Sequence[str],
) -> str:
    if not columns:
        raise ValueError("A primary key needs at least one column.")
    cols = ", ".join(quote_identifier(c) for c in columns)
    return (
        f"ALTER TABLE {name.quoted} ADD CONSTRAINT {quote_identifier(constraint_name)} "
        f"PRIMARY KEY ({cols})"
    )
