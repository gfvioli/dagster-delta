import json
from datetime import date, datetime
from decimal import Decimal

import polars as pl
import pyarrow as pa
import pytest
from deltalake import DeltaTable, QueryBuilder, write_deltalake

from dagster_delta._handler.utils import SqlDialect, create_predicate
from dagster_delta.unity_catalog import (
    UcColumn,
    UnsupportedUnityCatalogTypeError,
    cast_to_delta_schema,
    delta_schema_to_pyarrow,
    uc_column_types,
    uc_columns_to_delta_schema,
    uc_partition_columns,
)


def _field_json(
    name: str, type_: object, nullable: bool = True, metadata: dict | None = None
) -> str:
    return json.dumps(
        {"name": name, "type": type_, "nullable": nullable, "metadata": metadata or {}},
    )


def _uc_columns_from_delta(dt: DeltaTable, partition_by: list[str] | None = None) -> list[UcColumn]:
    """Simulate what Unity Catalog reports for a registered Delta table."""
    partition_by = partition_by or []
    fields = json.loads(dt.schema().to_json())["fields"]
    return [
        UcColumn(
            name=f["name"],
            type_json=json.dumps(f),
            position=i,
            partition_index=partition_by.index(f["name"]) if f["name"] in partition_by else None,
        )
        for i, f in enumerate(fields)
    ]


def test_type_json_primitives_and_nested():
    columns = [
        UcColumn("id", type_json=_field_json("id", "long", nullable=False), position=0),
        UcColumn("ts", type_json=_field_json("ts", "timestamp"), position=1),
        UcColumn("tn", type_json=_field_json("tn", "timestamp_ntz"), position=2),
        UcColumn("d", type_json=_field_json("d", "date"), position=3),
        UcColumn("amount", type_json=_field_json("amount", "decimal(10,2)"), position=4),
        UcColumn(
            "tags",
            type_json=_field_json(
                "tags",
                {"type": "array", "elementType": "string", "containsNull": True},
            ),
            position=5,
        ),
    ]
    arrow = delta_schema_to_pyarrow(uc_columns_to_delta_schema(columns))
    assert arrow.names == ["id", "ts", "tn", "d", "amount", "tags"]
    assert arrow.field("id").type == pa.int64()
    assert not arrow.field("id").nullable
    assert arrow.field("ts").type == pa.timestamp("us", "UTC")
    assert arrow.field("tn").type == pa.timestamp("us")
    assert arrow.field("d").type == pa.date32()
    assert arrow.field("amount").type == pa.decimal128(10, 2)
    assert arrow.field("tags").type.value_type == pa.string()


def test_columns_are_ordered_by_position():
    columns = [
        UcColumn("b", type_name="INT", position=1),
        UcColumn("a", type_name="STRING", position=0),
    ]
    assert delta_schema_to_pyarrow(uc_columns_to_delta_schema(columns)).names == ["a", "b"]


def test_char_varchar_are_strings_including_nested():
    columns = [
        UcColumn("c", type_json=_field_json("c", "char(3)"), position=0),
        UcColumn("v", type_json=_field_json("v", "VARCHAR(10)"), position=1),
        UcColumn(
            "m",
            type_json=_field_json(
                "m",
                {
                    "type": "map",
                    "keyType": "varchar(5)",
                    "valueType": {
                        "type": "struct",
                        "fields": [
                            {"name": "x", "type": "char(1)", "nullable": True, "metadata": {}},
                        ],
                    },
                    "valueContainsNull": True,
                },
            ),
            position=2,
        ),
        UcColumn("fallback", type_name="CHAR", position=3),
    ]
    schema = uc_columns_to_delta_schema(columns)
    types = uc_column_types(columns)
    assert types == {"c": "string", "v": "string", "fallback": "string"}
    m = delta_schema_to_pyarrow(schema).field("m").type
    assert m.key_type == pa.string()
    assert m.item_type.field("x").type == pa.string()


@pytest.mark.parametrize(
    ("type_name", "expected"),
    [
        ("BOOLEAN", pa.bool_()),
        ("BYTE", pa.int8()),
        ("SHORT", pa.int16()),
        ("INT", pa.int32()),
        ("LONG", pa.int64()),
        ("FLOAT", pa.float32()),
        ("DOUBLE", pa.float64()),
        ("DATE", pa.date32()),
        ("TIMESTAMP", pa.timestamp("us", "UTC")),
        ("TIMESTAMP_NTZ", pa.timestamp("us")),
        ("STRING", pa.string()),
        ("BINARY", pa.binary()),
    ],
)
def test_type_name_fallback(type_name: str, expected: pa.DataType):
    schema = uc_columns_to_delta_schema([UcColumn("x", type_name=type_name)])
    assert delta_schema_to_pyarrow(schema).field("x").type == expected


def test_type_name_fallback_decimal():
    columns = [UcColumn("x", type_name="DECIMAL", type_precision=12, type_scale=4)]
    assert delta_schema_to_pyarrow(uc_columns_to_delta_schema(columns)).field(
        "x",
    ).type == pa.decimal128(12, 4)

    with pytest.raises(UnsupportedUnityCatalogTypeError, match="precision"):
        uc_columns_to_delta_schema([UcColumn("x", type_name="DECIMAL")])


@pytest.mark.parametrize(
    "type_name", ["ARRAY", "STRUCT", "MAP", "GEOMETRY", "USER_DEFINED_TYPE", None]
)
def test_type_name_fallback_unsupported(type_name: str | None):
    with pytest.raises(UnsupportedUnityCatalogTypeError, match="type_json"):
        uc_columns_to_delta_schema([UcColumn("x", type_name=type_name, type_text="whatever")])


def test_invalid_type_json_raises_unsupported():
    with pytest.raises(UnsupportedUnityCatalogTypeError):
        uc_columns_to_delta_schema([UcColumn("x", type_json=_field_json("x", "geometry(4326)"))])


def test_empty_columns_raise():
    with pytest.raises(ValueError, match="no columns"):
        uc_columns_to_delta_schema([])


def test_from_dict_and_partition_columns():
    raw = [
        {"name": "value", "type_name": "DOUBLE", "position": 0},
        {"name": "region", "type_name": "STRING", "position": 1, "partition_index": 1},
        {
            "name": "dt",
            "type_name": "DATE",
            "position": 2,
            "partition_index": 0,
            "nullable": False,
            "comment": "partition date",
        },
    ]
    columns = [UcColumn.from_dict(c) for c in raw]
    assert columns[2].nullable is False
    assert columns[2].comment == "partition date"
    assert columns[0].nullable is True
    assert uc_partition_columns(columns) == ["dt", "region"]
    assert uc_column_types(columns) == {"value": "double", "region": "string", "dt": "date"}


def test_from_sdk_column_info():
    catalog = pytest.importorskip("databricks.sdk.service.catalog")
    info = catalog.ColumnInfo(
        name="ts",
        type_name=catalog.ColumnTypeName.TIMESTAMP_NTZ,
        type_text="timestamp_ntz",
        type_json=_field_json("ts", "timestamp_ntz"),
        position=0,
        partition_index=0,
    )
    column = UcColumn.from_sdk(info)
    assert column.type_name == "TIMESTAMP_NTZ"
    assert column.nullable is True
    assert uc_column_types([column]) == {"ts": "timestamp_ntz"}
    assert uc_partition_columns([column]) == ["ts"]


def test_uc_column_types_drive_databricks_predicate():
    columns = [
        UcColumn("ts", type_name="TIMESTAMP"),
        UcColumn("tn", type_name="TIMESTAMP_NTZ"),
        UcColumn("d", type_name="DATE"),
    ]
    filters = [
        ("ts", ">=", datetime(2024, 1, 1)),
        ("tn", ">=", datetime(2024, 1, 1)),
        ("d", "=", date(2024, 1, 1)),
    ]
    assert create_predicate(
        filters,
        dialect=SqlDialect.databricks,
        column_types=uc_column_types(columns),
    ) == (
        "`ts` >= TIMESTAMP '2024-01-01 00:00:00+00:00' "
        "AND `tn` >= TIMESTAMP_NTZ '2024-01-01 00:00:00' "
        "AND `d` = DATE '2024-01-01'"
    )


def test_delta_schema_to_pyarrow_column_selection():
    columns = [UcColumn("a", type_name="INT"), UcColumn("b", type_name="STRING")]
    schema = uc_columns_to_delta_schema(columns)
    assert delta_schema_to_pyarrow(schema, ["b", "a"]).names == ["b", "a"]
    with pytest.raises(ValueError, match="not part of the table schema"):
        delta_schema_to_pyarrow(schema, ["missing"])


def test_cast_raises_on_incompatible_types():
    schema = uc_columns_to_delta_schema([UcColumn("a", type_name="INT")])
    with pytest.raises(TypeError, match="Cannot cast column `a`"):
        cast_to_delta_schema(pa.table({"a": ["not-a-number"]}), schema)


def test_warehouse_result_matches_delta_rs_polars_dtypes(tmp_path):
    """The warehouse path, after casting, yields the same Polars dtypes as a delta-rs read."""
    source = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": ["a", "b"],
            "ts": pa.array([datetime(2024, 1, 1), datetime(2024, 1, 2)], pa.timestamp("us", "UTC")),
            "tn": pa.array([datetime(2024, 1, 1), datetime(2024, 1, 2)], pa.timestamp("us")),
            "dt": [date(2024, 1, 1), date(2024, 1, 2)],
            "amount": pa.array([Decimal("1.20"), Decimal("3.45")], pa.decimal128(10, 2)),
            "tags": [["x"], ["y", "z"]],
        },
    )
    write_deltalake(str(tmp_path), source, partition_by=["dt"])
    dt = DeltaTable(str(tmp_path))

    delta_rs_result = QueryBuilder().register("tbl", dt).execute("SELECT * FROM tbl").read_all()
    expected = pl.DataFrame(pa.table(delta_rs_result)).schema

    # What a SQL warehouse plausibly returns: different tz name, large strings, wider decimal.
    warehouse_result = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": pa.array(["a", "b"], pa.large_string()),
            "ts": pa.array(
                [datetime(2024, 1, 1), datetime(2024, 1, 2)],
                pa.timestamp("us", "Etc/UTC"),
            ),
            "tn": pa.array([datetime(2024, 1, 1), datetime(2024, 1, 2)], pa.timestamp("us")),
            "dt": [date(2024, 1, 1), date(2024, 1, 2)],
            "amount": pa.array([Decimal("1.20"), Decimal("3.45")], pa.decimal128(38, 2)),
            "tags": pa.array([["x"], ["y", "z"]], pa.list_(pa.large_string())),
        },
    )
    columns = _uc_columns_from_delta(dt, partition_by=["dt"])
    assert uc_partition_columns(columns) == ["dt"]

    casted = cast_to_delta_schema(warehouse_result, uc_columns_to_delta_schema(columns))
    actual = pl.DataFrame(casted).schema
    assert dict(actual) == {name: expected[name] for name in actual}
    assert casted.to_pylist() == warehouse_result.cast(casted.schema).to_pylist()


def test_cast_respects_column_subset_and_order():
    columns = [
        UcColumn("a", type_name="LONG", position=0),
        UcColumn("b", type_name="TIMESTAMP", position=1),
    ]
    schema = uc_columns_to_delta_schema(columns)
    data = pa.table(
        {
            "b": pa.array([datetime(2024, 1, 1)], pa.timestamp("us", "Etc/UTC")),
            "a": pa.array([1], pa.int32()),
        },
    )
    casted = cast_to_delta_schema(data, schema)
    assert casted.schema.names == ["b", "a"]
    assert casted.schema.field("a").type == pa.int64()
    assert casted.schema.field("b").type == pa.timestamp("us", "UTC")
