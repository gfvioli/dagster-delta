from __future__ import annotations

import re


class UnityCatalogError(Exception):
    """Base error for Unity Catalog support in dagster-delta."""


class UnityCatalogPermissionError(UnityCatalogError):
    """The authenticated principal is not allowed to perform an operation."""


class TableNotFoundOrNotVisibleError(UnityCatalogError):
    """The table does not exist, or the authenticated principal is not allowed to see it.

    Unity Catalog deliberately reports both cases the same way.
    """


class UnsupportedTableError(UnityCatalogError):
    """The table exists but cannot be used for the requested operation.

    Only Unity Catalog *external* Delta tables can be written by dagster-delta.
    """


class DirectReadNotAllowedError(UnityCatalogError):
    """`read_mode="direct"` was requested but the table cannot be read from storage directly."""


class LocationNotCoveredError(UnityCatalogError):
    """A table's storage location is not covered by the configured storage credentials."""


class TableRegistrationError(UnityCatalogError):
    """Data was written but registering / syncing the table in Unity Catalog failed."""


# Databricks error classes ("[TABLE_OR_VIEW_NOT_FOUND] ...") and SQLSTATEs.
_NOT_FOUND_ERROR_CLASSES = frozenset(
    {
        "TABLE_OR_VIEW_NOT_FOUND",
        "SCHEMA_NOT_FOUND",
        "CATALOG_NOT_FOUND",
        "NO_SUCH_CATALOG_EXCEPTION",
        "TABLE_DOES_NOT_EXIST",
        "SCHEMA_DOES_NOT_EXIST",
        "CATALOG_DOES_NOT_EXIST",
        "NOT_FOUND",
        "RESOURCE_DOES_NOT_EXIST",
    },
)
_NOT_FOUND_SQLSTATES = frozenset({"42P01", "3F000", "42704"})
_PERMISSION_ERROR_CLASSES = frozenset(
    {
        "INSUFFICIENT_PERMISSIONS",
        "PERMISSION_DENIED",
        "UNAUTHORIZED_ACCESS",
        "INSUFFICIENT_PRIVILEGES",
    },
)
_PERMISSION_SQLSTATES = frozenset({"42501"})

_ERROR_CLASS_RE = re.compile(r"\[([A-Z][A-Z0-9_]+)(?:\.[A-Z0-9_]+)*\]")
_SQLSTATE_RE = re.compile(r"SQLSTATE:\s*([0-9A-Z]{5})")
_ERROR_CODE_RE = re.compile(
    r"\b(PERMISSION_DENIED|NOT_FOUND|TABLE_DOES_NOT_EXIST|RESOURCE_DOES_NOT_EXIST)\b"
)


def error_kind(exc: BaseException) -> str | None:
    """Classify a Databricks error as ``"not_found"``, ``"permission"`` or ``None`` (other).

    Works for ``databricks-sdk`` errors (``NotFound``, ``PermissionDenied``, ``error_code``) and
    for ``databricks-sql-connector`` errors (``ServerOperationError``), which carry the
    Databricks error class and SQLSTATE in their message.
    """
    for cls in type(exc).__mro__:
        if cls.__name__ in ("NotFound", "ResourceDoesNotExist"):
            return "not_found"
        if cls.__name__ in ("PermissionDenied", "Unauthenticated"):
            return "permission"

    texts = [str(exc)]
    error_code = getattr(exc, "error_code", None)
    if error_code:
        texts.append(f"[{error_code}]")
    context = getattr(exc, "context", None)
    if isinstance(context, dict):
        texts.extend(str(v) for v in context.values() if isinstance(v, str))
    text = "\n".join(texts)

    classes = set(_ERROR_CLASS_RE.findall(text)) | set(_ERROR_CODE_RE.findall(text))
    sqlstates = set(_SQLSTATE_RE.findall(text))
    if classes & _PERMISSION_ERROR_CLASSES or sqlstates & _PERMISSION_SQLSTATES:
        return "permission"
    if classes & _NOT_FOUND_ERROR_CLASSES or sqlstates & _NOT_FOUND_SQLSTATES:
        return "not_found"
    return None


def _first_line(exc: BaseException) -> str:
    text = str(exc).strip()
    return text.splitlines()[0] if text else type(exc).__name__


def not_found_or_not_visible(
    table: str,
    catalog: str,
    schema: str,
    principal: str | None,
    cause: BaseException | None = None,
) -> TableNotFoundOrNotVisibleError:
    """Error for a table that Unity Catalog reports as missing."""
    who = f"'{principal}'" if principal else "the authenticated principal"
    message = (
        f"Table {table} was not found, or {who} is not allowed to see it (Unity Catalog reports "
        f"both cases as 'not found'). Check that the table exists and that {who} has USE CATALOG "
        f"on `{catalog}`, USE SCHEMA on `{catalog}.{schema}` and SELECT on the table."
    )
    if cause is not None:
        message += f" Original error: {_first_line(cause)}"
    return TableNotFoundOrNotVisibleError(message)


def permission_denied(
    action: str,
    target: str,
    principal: str | None,
    cause: BaseException | None = None,
) -> UnityCatalogPermissionError:
    """Error for an operation the principal is not allowed to perform."""
    who = f"'{principal}'" if principal else "The authenticated principal"
    message = f"{who} is not allowed to {action} {target}."
    if cause is not None:
        message += f" Original error: {_first_line(cause)}"
    return UnityCatalogPermissionError(message)
