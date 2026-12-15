import pytest

from dagster_delta.unity_catalog import StorageLocation, is_location_covered, parse_location

UC_LOCATION = "abfss://lake@myacct.dfs.core.windows.net/silver/sales/orders"


@pytest.mark.parametrize(
    "uri",
    [
        "abfss://lake@myacct.dfs.core.windows.net/silver/sales/orders",
        "abfs://lake@MyAcct.dfs.core.windows.net/silver/sales/orders/",
        "wasbs://lake@myacct.blob.core.windows.net/silver//sales/./orders",
    ],
)
def test_parse_azure_with_embedded_account(uri: str):
    assert parse_location(uri) == StorageLocation("azure", "myacct", "lake", "silver/sales/orders")


@pytest.mark.parametrize("scheme", ["az", "azure", "abfss", "adl"])
def test_parse_azure_without_account_uses_config(scheme: str):
    assert parse_location(
        f"{scheme}://lake/silver", azure_account_name="MyAcct"
    ) == StorageLocation(
        "azure",
        "myacct",
        "lake",
        "silver",
    )
    assert parse_location(f"{scheme}://lake/silver").account is None


def test_parse_other_providers():
    assert parse_location("s3://bucket/a/b") == StorageLocation("s3", None, "bucket", "a/b")
    assert parse_location("s3a://bucket/a") == StorageLocation("s3", None, "bucket", "a")
    assert parse_location("gs://bucket/a") == StorageLocation("gcs", None, "bucket", "a")
    assert parse_location("/tmp/lake/a") == StorageLocation("local", None, "", "tmp/lake/a")
    assert parse_location("file:///tmp/lake/a") == StorageLocation("local", None, "", "tmp/lake/a")


def test_parse_unsupported_scheme():
    with pytest.raises(ValueError, match="Unsupported storage location scheme"):
        parse_location("hdfs://namenode/a")


@pytest.mark.parametrize(
    ("prefixes", "expected"),
    [
        (["az://lake/silver"], True),  # dagster-delta style root + account_name
        (["abfss://lake@myacct.dfs.core.windows.net/"], True),  # whole container
        (["abfss://lake@myacct.dfs.core.windows.net/silver/sales/orders"], True),  # exact
        (["az://lake/silv"], False),  # not a path-segment prefix
        (["az://other/silver"], False),  # other container
        (["abfss://lake@otheracct.dfs.core.windows.net/silver"], False),  # other account
        (["s3://lake/silver"], False),  # other provider
        (["hdfs://x/y", "az://lake/silver"], True),  # unparseable prefixes are skipped
        ([], False),
    ],
)
def test_is_location_covered(prefixes: list[str], expected: bool):
    assert is_location_covered(UC_LOCATION, prefixes, azure_account_name="myacct") is expected


def test_azure_coverage_requires_known_account():
    # Without account_name an `az://` root cannot be proven to be the same storage account.
    assert not is_location_covered(UC_LOCATION, ["az://lake/silver"])


def test_unparseable_location_is_not_covered():
    assert not is_location_covered("hdfs://x/y", ["az://lake"], azure_account_name="myacct")


def test_local_coverage(tmp_path):
    root = tmp_path / "lake"
    assert is_location_covered(str(root / "s" / "t"), [str(root)])
    assert is_location_covered(f"file://{root}/s/t", [str(root)])
    assert not is_location_covered(str(tmp_path / "lake2" / "t"), [str(root)])


def test_parent_segments_cannot_escape_a_prefix():
    assert not is_location_covered(
        "abfss://lake@myacct.dfs.core.windows.net/silver/../gold/t",
        ["az://lake/silver"],
        azure_account_name="myacct",
    )
