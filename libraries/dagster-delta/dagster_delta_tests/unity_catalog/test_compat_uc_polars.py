"""The dagster-unity-catalog-polars test suite, ported to `UnityCatalogPolarsIOManager`.

Each test mirrors one in `libraries/dagster-unity-catalog-polars/dagster_uc_polars_tests`, using the
same contexts and metadata. Queries run against a real Delta table through the fake warehouse.
Intentional differences are marked with ``DIFFERENCE``.
"""

from __future__ import annotations

from typing import cast

import polars as pl
import pytest
from dagster import (
    AssetKey,
    InputContext,
    PartitionKeyRange,
    StaticPartitionsDefinition,
    build_input_context,
    build_output_context,
)
from dagster._core.types.dagster_type import resolve_dagster_type
from deltalake import write_deltalake
from polars.testing import assert_frame_equal

from dagster_delta import LocalConfig
from dagster_delta.unity_catalog import DatabricksConfig, UcTableName, UnityCatalogPolarsIOManager

from .conftest import FakeUnityCatalog, FakeWarehouse

SERVER_HOSTNAME = "adb-123.dagster-delta.invalid"
ENDPOINT = "/sql/1.0/warehouses/abc"  # old `endpoint` format is accepted as warehouse_id
TOKEN = "dapi-token"

UPSTREAM_METADATA = {"catalog": "cat", "schema": "sch", "table": "tbl"}
PARTITIONS_DEF = StaticPartitionsDefinition(["a", "b", "c", "o'neil"])

DATA = pl.DataFrame(
    {
        "a": [1, 2, 3, 4],
        "b": ["x", "y", "z", "w"],
        "part": ["a", "b", "c", "o'neil"],
    },
)


@pytest.fixture
def uc_table(
    tmp_path,
    fake_uc: tuple[FakeUnityCatalog, FakeWarehouse],
) -> tuple[FakeUnityCatalog, FakeWarehouse]:
    catalog, warehouse = fake_uc
    location = str(tmp_path / "cat" / "sch" / "tbl")
    write_deltalake(location, DATA.to_arrow(), partition_by=["part"])
    catalog.register_location(UcTableName("cat", "sch", "tbl"), location)
    return catalog, warehouse


def _load(manager, context: InputContext) -> pl.DataFrame:
    return cast(pl.DataFrame, manager.load_input(context))


def _manager(token_generator=lambda: TOKEN, **kwargs):  # noqa: ANN202
    io_manager = UnityCatalogPolarsIOManager(
        catalog="default_catalog",
        storage_options=LocalConfig(),
        databricks=DatabricksConfig(workspace_url=SERVER_HOSTNAME, warehouse_id=ENDPOINT),
        token_generator=token_generator,
        **kwargs,
    )
    return io_manager.create_io_manager(None)


def _input_context(
    upstream_metadata: dict | None = None,
    metadata: dict | None = None,
    typing_type: type = pl.DataFrame,
    **kwargs,
) -> InputContext:
    upstream = build_output_context(
        definition_metadata=UPSTREAM_METADATA if upstream_metadata is None else upstream_metadata,
    )
    return build_input_context(
        upstream_output=upstream,
        definition_metadata=metadata,
        dagster_type=resolve_dagster_type(typing_type),
        **kwargs,
    )


# --- test_io_manager.py ------------------------------------------------------------------


def test_init_accepts_old_connection_settings(uc_table):
    _, warehouse = uc_table
    config = DatabricksConfig(workspace_url=SERVER_HOSTNAME, warehouse_id=ENDPOINT)
    assert config.server_hostname == SERVER_HOSTNAME
    assert config.http_path == ENDPOINT
    _manager().load_input(_input_context())
    assert warehouse.token_generators[0]() == TOKEN


def test_load_input_returns_dataframe(uc_table):
    _, warehouse = uc_table
    result = _load(_manager(), _input_context())
    assert isinstance(result, pl.DataFrame)
    assert_frame_equal(result.sort("a"), DATA, check_column_order=False)
    assert warehouse.queries == ["SELECT * FROM `cat`.`sch`.`tbl`"]


def test_load_input_returns_lazyframe(uc_table):
    _, warehouse = uc_table
    result = _manager().load_input(_input_context(typing_type=pl.LazyFrame))
    assert isinstance(result, pl.LazyFrame)
    assert_frame_equal(result.collect().sort("a"), DATA, check_column_order=False)
    assert len(warehouse.queries) == 1


def test_load_input_uses_columns_and_predicate(uc_table):
    _, warehouse = uc_table
    result = _load(
        _manager(),
        _input_context(metadata={"columns": ["a", "b"], "predicate": "a > 1"}),
    )
    assert warehouse.queries == ["SELECT `a`, `b` FROM `cat`.`sch`.`tbl` WHERE a > 1"]
    assert sorted(result["a"].to_list()) == [2, 3, 4]


def test_input_metadata_overrides_upstream_metadata(uc_table):
    _, warehouse = uc_table
    upstream = {**UPSTREAM_METADATA, "columns": ["a"], "predicate": "a > 1"}
    _manager().load_input(
        _input_context(upstream_metadata=upstream, metadata={"columns": ["b"], "table": "other"}),
    )
    # columns from the input, predicate from upstream, location from upstream.
    assert warehouse.queries == ["SELECT `b` FROM `cat`.`sch`.`tbl` WHERE a > 1"]


def test_load_input_single_partition(uc_table):
    _, warehouse = uc_table
    result = _load(
        _manager(),
        _input_context(
            upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
            asset_key=AssetKey("my_asset"),
            asset_partition_key_range=PartitionKeyRange("b", "b"),
            asset_partitions_def=PARTITIONS_DEF,
        ),
    )
    assert warehouse.queries == ["SELECT * FROM `cat`.`sch`.`tbl` WHERE `part` = 'b'"]
    assert result["a"].to_list() == [2]


def test_load_input_single_partition_escapes_quotes(uc_table):
    _, warehouse = uc_table
    result = _load(
        _manager(),
        _input_context(
            upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
            asset_key=AssetKey("my_asset"),
            asset_partition_key_range=PartitionKeyRange("o'neil", "o'neil"),
            asset_partitions_def=PARTITIONS_DEF,
        ),
    )
    # DIFFERENCE: Databricks string literals use backslash escapes (old: 'o''neil').
    assert warehouse.queries[-1].endswith("WHERE `part` = 'o\\'neil'")
    assert result["a"].to_list() == [4]


def test_load_input_multiple_partitions(uc_table):
    _, warehouse = uc_table
    result = _load(
        _manager(),
        _input_context(
            upstream_metadata={**UPSTREAM_METADATA, "partition_expr": "part"},
            metadata={"predicate": "a > 1"},
            asset_key=AssetKey("my_asset"),
            asset_partition_key_range=PartitionKeyRange("a", "c"),
            asset_partitions_def=PARTITIONS_DEF,
        ),
    )
    query = warehouse.queries[-1]
    # DIFFERENCE: partition filter first, user predicate parenthesized second (same semantics).
    prefix = "SELECT * FROM `cat`.`sch`.`tbl` WHERE `part` in ("
    suffix = ") AND (a > 1)"
    assert query.startswith(prefix)
    assert query.endswith(suffix)
    values = query[len(prefix) : -len(suffix)].split(", ")
    assert sorted(values) == ["'a'", "'b'", "'c'"]
    assert sorted(result["a"].to_list()) == [2, 3]


@pytest.mark.parametrize("missing", ["catalog", "schema"])
def test_load_input_defaults_when_location_metadata_missing(uc_table, missing):
    """DIFFERENCE: the old manager raised "<x> not present in metadata"; the new one falls back
    to the IO manager `catalog` / the `schema` config or "public", like DeltaLakeIOManager.
    """
    _, warehouse = uc_table
    upstream = {k: v for k, v in UPSTREAM_METADATA.items() if k != missing}
    with pytest.raises(Exception, match="not found"):
        _manager().load_input(_input_context(upstream_metadata=upstream))
    expected = "default_catalog.sch.tbl" if missing == "catalog" else "cat.public.tbl"
    assert warehouse.queries == []
    with pytest.raises(Exception, match=expected.replace(".", r"\.")):
        _manager().load_input(_input_context(upstream_metadata=upstream))


def test_load_input_raises_without_upstream_output(uc_table):
    _, warehouse = uc_table
    with pytest.raises(Exception):  # noqa: B017, PT011
        _manager().load_input(build_input_context())
    assert warehouse.queries == []


@pytest.mark.usefixtures("uc_table")
def test_handle_output_requires_root_uri():
    """DIFFERENCE: outputs are supported (external tables); a read-only manager says why not."""
    with pytest.raises(Exception, match="requires `root_uri`"):
        _manager().handle_output(
            build_output_context(definition_metadata=UPSTREAM_METADATA),
            DATA,
        )


def test_debug_limit(uc_table):
    _, warehouse = uc_table
    result = _load(_manager(debug_limit=2), _input_context(metadata={"columns": ["a"]}))
    assert warehouse.queries == ["SELECT `a` FROM `cat`.`sch`.`tbl` LIMIT 2"]
    assert result.height == 2


# --- test_utils.py (read_uc_table) --------------------------------------------------------


def test_token_generator_called_for_every_query(uc_table):
    """read_uc_table calls the non-cached token generator once per query."""
    _, warehouse = uc_table
    calls: list[int] = []

    def token_generator() -> str:
        calls.append(1)
        return f"tok{len(calls)}"

    manager = _manager(token_generator)
    manager.load_input(_input_context())
    manager.load_input(_input_context())
    assert warehouse.token_generators == [token_generator]
    assert len(warehouse.queries) == 2
