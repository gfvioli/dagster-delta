import pytest

from dagster_delta.unity_catalog import UcTableName, parse_location
from dagster_delta.unity_catalog.sql import (
    add_primary_key_statement,
    column_comment_statement,
    comment_on_table_statement,
    create_external_table_statement,
    select_statement,
    string_literal,
)

NAME = UcTableName("main", "sales", "orders")


def test_string_literal_escapes():
    assert string_literal("it's") == "'it\\'s'"
    assert string_literal("back\\slash") == "'back\\\\slash'"


def test_select_statement():
    assert select_statement(NAME) == "SELECT * FROM `main`.`sales`.`orders`"
    assert (
        select_statement(NAME, ["a", "we`ird"], "`a` = 1", version=3)
        == "SELECT `a`, `we``ird` FROM `main`.`sales`.`orders` VERSION AS OF 3 WHERE `a` = 1"
    )


def test_create_external_table_rejects_quotes():
    with pytest.raises(ValueError, match="quotes"):
        create_external_table_statement(NAME, "abfss://c@a.dfs.core.windows.net/x'; DROP")


def test_comments_and_pk():
    assert (
        comment_on_table_statement(NAME, None) == "COMMENT ON TABLE `main`.`sales`.`orders` IS NULL"
    )
    assert (
        column_comment_statement(NAME, "a", "x")
        == "ALTER TABLE `main`.`sales`.`orders` ALTER COLUMN `a` COMMENT 'x'"
    )
    with pytest.raises(ValueError, match="at least one column"):
        add_primary_key_statement(NAME, "pk", [])


@pytest.mark.parametrize(
    ("uri", "account", "expected"),
    [
        ("az://lake/silver/t", "acct", "abfss://lake@acct.dfs.core.windows.net/silver/t"),
        (
            "abfss://lake@acct.dfs.core.windows.net/silver/t/",
            None,
            "abfss://lake@acct.dfs.core.windows.net/silver/t",
        ),
        ("s3a://bucket/x", None, "s3://bucket/x"),
        ("gs://bucket", None, "gs://bucket"),
        ("/tmp/x", None, "file:///tmp/x"),
    ],
)
def test_location_to_uri(uri: str, account: str | None, expected: str):
    assert parse_location(uri, account).to_uri() == expected


def test_azure_to_uri_needs_account():
    with pytest.raises(ValueError, match="account_name"):
        parse_location("az://lake/x").to_uri()
