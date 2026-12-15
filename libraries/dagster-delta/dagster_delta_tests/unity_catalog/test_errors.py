import pytest

from dagster_delta.unity_catalog.errors import (
    error_kind,
    not_found_or_not_visible,
    permission_denied,
)


@pytest.mark.parametrize(
    ("message", "kind"),
    [
        (
            "[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`s`.`t` cannot be found. "
            "SQLSTATE: 42P01",
            "not_found",
        ),
        ("[SCHEMA_NOT_FOUND] The schema `main`.`s` cannot be found.", "not_found"),
        ("Something SQLSTATE: 42P01", "not_found"),
        (
            "[INSUFFICIENT_PERMISSIONS] Insufficient privileges: User does not have USE SCHEMA "
            "on Schema 'main.s'. SQLSTATE: 42501",
            "permission",
        ),
        ("PERMISSION_DENIED: User does not have SELECT on table", "permission"),
        ("[PARSE_SYNTAX_ERROR] Syntax error at or near 'FORM'. SQLSTATE: 42601", None),
        ("connection reset by peer", None),
    ],
)
def test_error_kind_from_message(message: str, kind: str | None):
    assert error_kind(RuntimeError(message)) == kind


def test_error_kind_from_sql_connector_server_operation_error():
    exc_module = pytest.importorskip("databricks.sql.exc")
    error = exc_module.ServerOperationError(
        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`s`.`t` cannot be found.",
        {"diagnostic-info": "org.apache.spark.sql.AnalysisException ..."},
    )
    assert error_kind(error) == "not_found"

    error = exc_module.ServerOperationError(
        "Operation failed",
        {"diagnostic-info": "[INSUFFICIENT_PERMISSIONS] ... SQLSTATE: 42501"},
    )
    assert error_kind(error) == "permission"


def test_error_kind_from_sdk_errors():
    errors = pytest.importorskip("databricks.sdk.errors")
    assert error_kind(errors.NotFound("nope")) == "not_found"
    assert error_kind(errors.ResourceDoesNotExist("nope")) == "not_found"
    assert error_kind(errors.PermissionDenied("nope")) == "permission"
    assert error_kind(errors.DatabricksError("x", error_code="TABLE_DOES_NOT_EXIST")) == "not_found"
    assert error_kind(errors.DatabricksError("boom", error_code="INTERNAL_ERROR")) is None


def test_messages():
    err = not_found_or_not_visible("main.s.t", "main", "s", "sp@example.com", RuntimeError("x\ny"))
    assert "'sp@example.com'" in str(err)
    assert "USE CATALOG on `main`" in str(err)
    assert str(err).endswith("Original error: x")

    err = not_found_or_not_visible("main.s.t", "main", "s", None)
    assert "the authenticated principal" in str(err)

    err = permission_denied("read", "main.s.t", None)
    assert str(err) == "The authenticated principal is not allowed to read main.s.t."
