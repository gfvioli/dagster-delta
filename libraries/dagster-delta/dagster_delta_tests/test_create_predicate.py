from datetime import date, datetime, timedelta, timezone

import pytest
from dagster import TimeWindow
from dagster._core.storage.db_io_manager import TablePartitionDimension
from deltalake.schema import Field, PrimitiveType, Schema

from dagster_delta._handler.utils.dnf import (
    _value_dnf,
    partition_dimensions_to_dnf,
    primitive_column_types,
)
from dagster_delta._handler.utils.predicates import SqlDialect, create_predicate


def test_create_predicate_string_list_proper_escaping():
    filters = [("country", "IN", ["foo", "bar", "ba'z", "ba''z"])]

    pred = create_predicate(filters)

    assert pred == "`country` IN ('foo', 'bar', 'ba''z', 'ba''''z')"


def test_create_predicate_string_additional_filters():
    filters = [("country", "IN", ["foo", "bar", "ba'z", "ba''z"])]
    add_pred_str = "flag in ('red','white','blue')"
    pred = create_predicate(filters, add_pred_str)

    assert (
        pred
        == "`country` IN ('foo', 'bar', 'ba''z', 'ba''''z') AND (flag in ('red','white','blue'))"
    )


def test_create_predicate_or_precedence():
    filters = [("country", "=", "US")]
    add_pred_str = "a = 1 OR b = 2"
    pred = create_predicate(filters, add_pred_str)

    assert pred == "`country` = 'US' AND (a = 1 OR b = 2)"


def test_create_predicate_string_no_partition():
    filters = None
    add_pred_str = "flag in ('red','white','blue')"
    pred = create_predicate(filters, add_pred_str)

    assert pred == "flag in ('red','white','blue')"


def test_partition_dimensions_to_dnf_empty_partitions():
    schema = Schema(
        [
            Field("country", PrimitiveType("string")),
            Field("dt", PrimitiveType("date")),
        ],
    )
    dims = [
        TablePartitionDimension(partition_expr="country", partitions=[]),
        TablePartitionDimension(partition_expr="dt", partitions=[]),
    ]
    assert partition_dimensions_to_dnf(dims, schema) is None
    assert _value_dnf(TablePartitionDimension(partition_expr="country", partitions=[])) == []
    assert _value_dnf(TablePartitionDimension(partition_expr="country", partitions=())) == []


def test_create_predicate_numeric_list():
    assert create_predicate([("a", "in", [1])]) == "`a` in (1)"
    assert create_predicate([("a", "in", [1, 2])]) == "`a` in (1, 2)"


def test_partition_dimensions_to_dnf_timestamp_ntz():
    schema = Schema([Field("ts", PrimitiveType("timestamp_ntz"))])
    tz_plus_2 = timezone(timedelta(hours=2))
    dims = [
        TablePartitionDimension(
            partition_expr="ts",
            partitions=TimeWindow(
                datetime(2024, 1, 1, 0, 0, tzinfo=tz_plus_2),
                datetime(2024, 1, 2, 0, 0, tzinfo=tz_plus_2),
            ),
        ),
    ]
    dnf = partition_dimensions_to_dnf(dims, schema)
    assert dnf == [
        ("ts", ">=", datetime(2024, 1, 1, 0, 0)),
        ("ts", "<", datetime(2024, 1, 2, 0, 0)),
    ]


def test_partition_dimensions_to_dnf_timestamp_converts_non_utc_to_utc():
    schema = Schema([Field("ts", PrimitiveType("timestamp"))])
    tz_plus_2 = timezone(timedelta(hours=2))
    dims = [
        TablePartitionDimension(
            partition_expr="ts",
            partitions=TimeWindow(
                datetime(2024, 1, 1, 0, 0, tzinfo=tz_plus_2),
                datetime(2024, 1, 2, 0, 0, tzinfo=tz_plus_2),
            ),
        ),
    ]
    dnf = partition_dimensions_to_dnf(dims, schema)
    assert dnf == [
        ("ts", ">=", datetime(2023, 12, 31, 22, 0)),
        ("ts", "<", datetime(2024, 1, 1, 22, 0)),
    ]


@pytest.mark.parametrize("int_type", ["byte", "short", "integer", "long"])
def test_partition_dimensions_to_dnf_integer_types(int_type: str):
    schema = Schema(
        [
            Field("dt_int", PrimitiveType(int_type)),
            Field("part_id", PrimitiveType(int_type)),
        ],
    )
    tw_dims = [
        TablePartitionDimension(
            partition_expr="dt_int",
            partitions=TimeWindow(datetime(2024, 1, 1), datetime(2024, 1, 2)),
        ),
    ]
    tw_dnf = partition_dimensions_to_dnf(tw_dims, schema, date_format={"dt_int": "%Y%m%d"})
    assert tw_dnf == [
        ("dt_int", ">=", 20240101),
        ("dt_int", "<", 20240102),
    ]
    assert create_predicate(tw_dnf) == "`dt_int` >= 20240101 AND `dt_int` < 20240102"

    single_static = [TablePartitionDimension(partition_expr="part_id", partitions=["1"])]
    single_dnf = partition_dimensions_to_dnf(single_static, schema)
    assert single_dnf == [("part_id", "=", 1)]
    assert create_predicate(single_dnf) == "`part_id` = 1"

    multi_static = [TablePartitionDimension(partition_expr="part_id", partitions=["1", "2"])]
    multi_dnf = partition_dimensions_to_dnf(multi_static, schema)
    assert multi_dnf is not None
    assert len(multi_dnf) == 1
    col, op, vals = multi_dnf[0]
    assert (col, op) == ("part_id", "in")
    assert sorted(vals) == [1, 2]
    assert create_predicate([("part_id", "in", sorted(vals))]) == "`part_id` in (1, 2)"


# --- Dialect-aware rendering -------------------------------------------------------------

TZ_PLUS_2 = timezone(timedelta(hours=2))


def _tz_window() -> TimeWindow:
    return TimeWindow(
        datetime(2024, 1, 1, 0, 0, tzinfo=TZ_PLUS_2),
        datetime(2024, 1, 2, 0, 0, tzinfo=TZ_PLUS_2),
    )


def test_create_predicate_default_dialect_is_datafusion():
    filters = [("ts", ">=", datetime(2024, 1, 1)), ("d", "=", date(2024, 1, 1))]
    assert create_predicate(filters) == create_predicate(filters, dialect=SqlDialect.datafusion)
    assert create_predicate(filters) == "`ts` >= '2024-01-01 00:00:00' AND `d` = '2024-01-01'"


def test_create_predicate_dialect_accepts_string_value():
    filters = [("d", "=", date(2024, 1, 1))]
    assert (
        create_predicate(filters, dialect="databricks", column_types={"d": "date"})  # type: ignore[arg-type]
        == "`d` = DATE '2024-01-01'"
    )


def test_databricks_timestamp_is_explicit_utc():
    schema = Schema([Field("ts", PrimitiveType("timestamp"))])
    dims = [TablePartitionDimension(partition_expr="ts", partitions=_tz_window())]
    dnf = partition_dimensions_to_dnf(dims, schema)

    pred = create_predicate(
        dnf,
        dialect=SqlDialect.databricks,
        column_types=primitive_column_types(schema),
    )
    assert pred == (
        "`ts` >= TIMESTAMP '2023-12-31 22:00:00+00:00' "
        "AND `ts` < TIMESTAMP '2024-01-01 22:00:00+00:00'"
    )
    # DataFusion rendering of the same DNF is unchanged.
    assert create_predicate(dnf) == "`ts` >= '2023-12-31 22:00:00' AND `ts` < '2024-01-01 22:00:00'"


def test_databricks_timestamp_aware_value_is_converted_to_utc():
    filters = [("ts", "=", datetime(2024, 1, 1, 2, 0, tzinfo=TZ_PLUS_2))]
    assert (
        create_predicate(filters, dialect=SqlDialect.databricks, column_types={"ts": "timestamp"})
        == "`ts` = TIMESTAMP '2024-01-01 00:00:00+00:00'"
    )


def test_databricks_timestamp_ntz_keeps_wall_clock():
    schema = Schema([Field("ts", PrimitiveType("timestamp_ntz"))])
    dims = [TablePartitionDimension(partition_expr="ts", partitions=_tz_window())]
    dnf = partition_dimensions_to_dnf(dims, schema)

    pred = create_predicate(
        dnf,
        dialect=SqlDialect.databricks,
        column_types=primitive_column_types(schema),
    )
    assert pred == (
        "`ts` >= TIMESTAMP_NTZ '2024-01-01 00:00:00' AND `ts` < TIMESTAMP_NTZ '2024-01-02 00:00:00'"
    )


def test_databricks_date_window():
    schema = Schema([Field("dt", PrimitiveType("date"))])
    dims = [
        TablePartitionDimension(
            partition_expr="dt",
            partitions=TimeWindow(datetime(2024, 1, 1), datetime(2024, 1, 3)),
        ),
    ]
    dnf = partition_dimensions_to_dnf(dims, schema)
    pred = create_predicate(
        dnf,
        dialect=SqlDialect.databricks,
        column_types=primitive_column_types(schema),
    )
    assert pred == "`dt` >= DATE '2024-01-01' AND `dt` < DATE '2024-01-03'"


def test_databricks_single_point_window_uses_equality():
    filters = [("dt", "=", date(2024, 1, 1))]
    assert (
        create_predicate(filters, dialect=SqlDialect.databricks, column_types={"dt": "date"})
        == "`dt` = DATE '2024-01-01'"
    )


def test_databricks_date_column_with_datetime_value_truncates():
    filters = [("dt", ">=", datetime(2024, 1, 1, 13, 30))]
    assert (
        create_predicate(filters, dialect=SqlDialect.databricks, column_types={"dt": "date"})
        == "`dt` >= DATE '2024-01-01'"
    )


def test_databricks_datetime_without_column_type_raises():
    with pytest.raises(ValueError, match="column type"):
        create_predicate([("ts", ">=", datetime(2024, 1, 1))], dialect=SqlDialect.databricks)
    with pytest.raises(ValueError, match="column type"):
        create_predicate(
            [("ts", ">=", datetime(2024, 1, 1))],
            dialect=SqlDialect.databricks,
            column_types={"ts": "string"},
        )


def test_databricks_non_datetime_values_match_datafusion():
    filters = [
        ("country", "in", ["NL", "BE"]),
        ("region", "=", "EU"),
        ("part_id", "in", [1, 2]),
        ("dt_int", ">=", 20240101),
    ]
    expected = (
        "`country` in ('NL', 'BE') AND `region` = 'EU' "
        "AND `part_id` in (1, 2) AND `dt_int` >= 20240101"
    )
    assert create_predicate(filters) == expected
    # No column_types needed when there are no datetime values.
    assert create_predicate(filters, dialect=SqlDialect.databricks) == expected


def test_string_escaping_per_dialect():
    filters = [("country", "in", ["B'E", "a\\b"]), ("name", "=", "o'neil")]
    # DataFusion: doubled quotes; backslashes are literal.
    assert create_predicate(filters) == "`country` in ('B''E', 'a\\b') AND `name` = 'o''neil'"
    # Databricks: backslash escapes ('a''b' would be concatenated to 'ab' by Spark SQL).
    assert (
        create_predicate(filters, dialect=SqlDialect.databricks)
        == "`country` in ('B\\'E', 'a\\\\b') AND `name` = 'o\\'neil'"
    )


def test_databricks_target_alias_and_user_predicate():
    filters = [("dt", "=", date(2024, 1, 1))]
    pred = create_predicate(
        filters,
        "a = 1 OR b = 2",
        target_alias="t",
        dialect=SqlDialect.databricks,
        column_types={"dt": "date"},
    )
    assert pred == "t.`dt` = DATE '2024-01-01' AND (a = 1 OR b = 2)"


def test_primitive_column_types_skips_nested():
    from deltalake.schema import StructType

    schema = Schema(
        [
            Field("ts", PrimitiveType("timestamp_ntz")),
            Field("n", PrimitiveType("long")),
            Field("s", StructType([Field("x", PrimitiveType("string"))])),
        ],
    )
    assert primitive_column_types(schema) == {"ts": "timestamp_ntz", "n": "long"}
