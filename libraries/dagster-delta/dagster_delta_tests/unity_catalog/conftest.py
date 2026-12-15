"""In-memory Unity Catalog + SQL warehouse fakes for IO manager tests.

The fake warehouse executes the Databricks SQL statements the IO manager generates:
`CREATE TABLE ... LOCATION` registers the Delta table found at the location, `REPAIR TABLE`
refreshes columns from the Delta log, `COMMENT` / `ALTER` statements update the catalog, and
`SELECT`s are translated to DataFusion and run against the real Delta table with delta-rs.
"""

from __future__ import annotations

import json
import re
from dataclasses import replace
from types import SimpleNamespace

import pyarrow as pa
import pytest
from deltalake import DeltaTable, QueryBuilder

import dagster_delta.unity_catalog.io_manager as io_manager_module
from dagster_delta.unity_catalog import (
    UcColumn,
    UcTable,
    UcTableName,
    UnityCatalogClient,
    parse_location,
)


def _columns_from_delta(location: str) -> tuple[UcColumn, ...]:
    dt = DeltaTable(location)
    partitions = dt.metadata().partition_columns
    fields = json.loads(dt.schema().to_json())["fields"]
    return tuple(
        UcColumn(
            name=f["name"],
            type_json=json.dumps(f),
            nullable=f.get("nullable", True),
            position=i,
            partition_index=partitions.index(f["name"]) if f["name"] in partitions else None,
        )
        for i, f in enumerate(fields)
    )


class FakeUnityCatalog:
    """Stand-in for `UnityCatalogClient`."""

    def __init__(self):
        self.tables: dict[str, UcTable] = {}
        self.hidden: set[str] = set()  # exist but are not visible to the principal
        self.token_generators: list = []  # token_generator passed to each from_config call
        self.token_refreshes = 0
        self.workspace_client = SimpleNamespace(config=None)

    def refresh_token(self) -> None:  # noqa: D102
        self.token_refreshes += 1

    def principal(self) -> str:  # noqa: D102
        return "sp-dagster@example.com"

    def get_table(self, name: UcTableName) -> UcTable | None:  # noqa: D102
        if name.full_name in self.hidden:
            return None
        return self.tables.get(name.full_name)

    def add_table(self, table: UcTable) -> None:  # noqa: D102
        self.tables[table.name.full_name] = table

    def register_location(self, name: UcTableName, location: str, **overrides) -> UcTable:  # noqa: D102
        table = UcTable(
            name=name,
            table_type="EXTERNAL",
            data_source_format="DELTA",
            storage_location=location,
            columns=_columns_from_delta(location),
        )
        table = replace(table, **overrides)
        self.add_table(table)
        return table


_QUOTED_NAME = r"`((?:[^`]|``)+)`\.`((?:[^`]|``)+)`\.`((?:[^`]|``)+)`"


def _unquote(s: str) -> str:
    return s.replace("``", "`")


def _unescape(s: str) -> str:
    return s.replace("\\'", "'").replace("\\\\", "\\")


class FakeWarehouse:
    """Stand-in for `SqlWarehouse`."""

    def __init__(self, catalog: FakeUnityCatalog, available: bool = True):
        self.catalog = catalog
        self.available = available
        self.statements: list[str] = []
        self.queries: list[str] = []
        self.fail_with: Exception | None = None
        self.token_generators: list = []

    def _table(self, sql: str) -> tuple[UcTableName, UcTable]:
        m = re.search(_QUOTED_NAME, sql)
        assert m, sql
        name = UcTableName(*(_unquote(g) for g in m.groups()))
        return name, self.catalog.tables[name.full_name]

    def execute(self, statements) -> None:  # noqa: D102
        for statement in statements:
            if self.fail_with is not None:
                raise self.fail_with
            self.statements.append(statement)
            self._apply(statement)

    def _apply(self, statement: str) -> None:
        m = re.fullmatch(
            rf"CREATE TABLE IF NOT EXISTS {_QUOTED_NAME} USING DELTA LOCATION '([^']*)'",
            statement,
        )
        if m:
            name = UcTableName(*(_unquote(g) for g in m.groups()[:3]))
            if name.full_name not in self.catalog.tables:
                location = m.group(4)
                local = parse_location(location)
                path = "/" + local.path if local.provider == "local" else location
                self.catalog.register_location(name, path)
            self.catalog.hidden.discard(name.full_name)
            return

        name, table = self._table(statement)
        if statement.endswith("SYNC METADATA"):
            self.catalog.add_table(
                replace(table, columns=_columns_from_delta(table.storage_location or "")),
            )
        elif m := re.search(r"COMMENT ON TABLE .* IS (NULL|'(.*)')$", statement):
            self.catalog.add_table(
                replace(table, comment=_unescape(m.group(2)) if m.group(2) else None)
            )
        elif m := re.search(r"ALTER COLUMN `(.+)` COMMENT '(.*)'$", statement):
            col, comment = _unquote(m.group(1)), _unescape(m.group(2))
            columns = tuple(
                replace(c, comment=comment) if c.name == col else c for c in table.columns
            )
            self.catalog.add_table(replace(table, columns=columns))
        elif m := re.search(r"ALTER COLUMN `(.+)` SET NOT NULL$", statement):
            col = _unquote(m.group(1))
            columns = tuple(
                replace(c, nullable=False) if c.name == col else c for c in table.columns
            )
            self.catalog.add_table(replace(table, columns=columns))
        elif statement.endswith("DROP PRIMARY KEY IF EXISTS"):
            self.catalog.add_table(replace(table, primary_key=None, primary_key_name=None))
        elif m := re.search(r"ADD CONSTRAINT `(.+)` PRIMARY KEY \((.*)\)$", statement):
            cols = tuple(_unquote(c.strip().strip("`")) for c in m.group(2).split(","))
            self.catalog.add_table(
                replace(table, primary_key=cols, primary_key_name=_unquote(m.group(1))),
            )
        else:
            raise AssertionError(f"Unexpected statement: {statement}")

    def fetch_arrow(self, query: str) -> pa.Table:  # noqa: D102
        if self.fail_with is not None:
            raise self.fail_with
        self.queries.append(query)
        _, table = self._table(query)
        version = None
        if m := re.search(r" VERSION AS OF (\d+)", query):
            version = int(m.group(1))
            query = query.replace(m.group(0), "")
        # Databricks SQL -> DataFusion
        query = query.replace("\\\\", "\x00").replace("\\'", "''").replace("\x00", "\\")
        query = re.sub(_QUOTED_NAME, "tbl", query)
        query = re.sub(r"TIMESTAMP '([^']*)\+00:00'", r"'\1'", query)
        query = re.sub(r"(TIMESTAMP_NTZ|DATE) '", "'", query)
        dt = DeltaTable(table.storage_location or "", version=version)
        result = pa.table(QueryBuilder().register("tbl", dt).execute(query).read_all())
        # Mimic warehouse result types that differ from delta-rs.
        fields = []
        for f in result.schema:
            if pa.types.is_timestamp(f.type) and f.type.tz == "UTC":
                f = f.with_type(pa.timestamp("us", "Etc/UTC"))
            elif f.type == pa.string_view():
                f = f.with_type(pa.large_string())
            fields.append(f)
        return result.cast(pa.schema(fields))


@pytest.fixture
def fake_uc(monkeypatch) -> tuple[FakeUnityCatalog, FakeWarehouse]:
    catalog = FakeUnityCatalog()
    warehouse = FakeWarehouse(catalog)

    def _from_config(_config, token_generator=None) -> FakeUnityCatalog:
        catalog.token_generators.append(token_generator)
        return catalog

    monkeypatch.setattr(UnityCatalogClient, "from_config", staticmethod(_from_config))

    def _warehouse(config, _sdk_config=None, token_generator=None) -> FakeWarehouse:
        warehouse.token_generators.append(token_generator)
        warehouse.available = bool(config.warehouse_id)
        return warehouse

    monkeypatch.setattr(io_manager_module, "SqlWarehouse", _warehouse)
    return catalog, warehouse


@pytest.fixture(autouse=True)
def _no_databricks_network(monkeypatch):
    """Newer databricks-sdk versions fetch host metadata while building a Config; keep tests offline."""
    try:
        from databricks.sdk.config import Config
    except ImportError:
        return
    monkeypatch.setattr(Config, "_resolve_host_metadata", lambda _self: None, raising=False)
