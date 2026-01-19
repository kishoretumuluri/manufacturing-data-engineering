import os
import sys
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit

# CRITICAL: set Python executable BEFORE Spark starts
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Spark Test Fixture
@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("Task3_Unit_Tests")
        .getOrCreate()
    )
    yield spark
    spark.stop()

# Test 1: Null Handling Logic
def test_null_value_handling_in_manufacturing_data(spark):
    data = [
        (None, None, None, None, None),
        (100, 95, 5, 2, 10.5)
    ]

    columns = [
        "planned_qty",
        "produced_qty",
        "scrap_qty",
        "defects_count",
        "energy_kwh"
    ]

    df = spark.createDataFrame(data, columns)

    cleaned_df = df.fillna({
        "planned_qty": 0,
        "produced_qty": 0,
        "scrap_qty": 0,
        "defects_count": 0,
        "energy_kwh": 0
    })

    result = cleaned_df.first()

    assert result["planned_qty"] == 0
    assert result["produced_qty"] == 0
    assert result["scrap_qty"] == 0
    assert result["defects_count"] == 0
    assert result["energy_kwh"] == 0

# Test 2: Fact Table Schema
def test_fact_table_schema_after_join(spark):
    manufacturing_data = [
        ("2024-01-01", 1, 1, 101, 100, 98, 2, 1, 60, 0.85, 0.9, 0.95, 0.98, 12.3)
    ]

    maintenance_data = [
        (1, 1, 45, 1200.50)
    ]

    manufacturing_columns = [
        "timestamp", "factory_id", "line_id", "operator_id",
        "planned_qty", "produced_qty", "scrap_qty",
        "defects_count", "cycle_time_s", "oee",
        "availability", "performance", "quality", "energy_kwh"
    ]

    maintenance_columns = [
        "factory_id", "line_id", "downtime_min", "cost_eur"
    ]

    df_m = spark.createDataFrame(manufacturing_data, manufacturing_columns)
    df_mt = spark.createDataFrame(maintenance_data, maintenance_columns)

    fact_df = df_m.alias("m").join(
        df_mt.alias("mt"),
        (col("m.factory_id") == col("mt.factory_id")) &
        (col("m.line_id") == col("mt.line_id")),
        "left"
    ).select(
        col("m.timestamp").alias("event_timestamp"),
        col("m.factory_id"),
        col("m.line_id"),
        col("m.operator_id"),
        col("m.planned_qty"),
        col("m.produced_qty"),
        col("m.scrap_qty"),
        col("m.defects_count"),
        col("m.cycle_time_s"),
        col("m.oee"),
        col("m.availability"),
        col("m.performance"),
        col("m.quality"),
        col("mt.downtime_min"),
        col("mt.cost_eur"),
        col("m.energy_kwh")
    )

    expected_columns = {
        "event_timestamp", "factory_id", "line_id", "operator_id",
        "planned_qty", "produced_qty", "scrap_qty", "defects_count",
        "cycle_time_s", "oee", "availability", "performance",
        "quality", "downtime_min", "cost_eur", "energy_kwh"
    }

    assert set(fact_df.columns) == expected_columns
