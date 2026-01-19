from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit

def main():

    # Spark Session (Docker / Linux safe)
    spark = (
        SparkSession.builder
        .appName("Task3_PySpark_Pipeline")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Input paths (ABSOLUTE paths inside container)
    manufacturing_path = "/app/data/manufacturing_factory_dataset.csv"
    maintenance_path = "/app/data/maintenance_events.csv"

    # Read input data
    df_m = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(manufacturing_path)
    )

    df_mt = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(maintenance_path)
    )

    # Data cleaning

    df_m = df_m.fillna({
        "planned_qty": 0,
        "produced_qty": 0,
        "scrap_qty": 0,
        "defects_count": 0,
        "energy_kwh": 0
    })

    df_mt = df_mt.withColumn(
        "parts_used",
        when(col("parts_used").isNull(), lit("No_Parts"))
        .otherwise(col("parts_used"))
    )

    # Fact table creation
    fact_df = (
        df_m.alias("m")
        .join(
            df_mt.alias("mt"),
            (col("m.factory_id") == col("mt.factory_id")) &
            (col("m.line_id") == col("mt.line_id")),
            "left"
        )
        .select(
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
    )

    # Output paths
    csv_output_path = "/app/output/csv"
    parquet_output_path = "/app/output/parquet"

    # Write output (single file for easier validation)
    (
        fact_df
        .coalesce(1)
        .write
        .mode("overwrite")
        .csv(csv_output_path)
    )

    (
        fact_df
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(parquet_output_path)
    )

    spark.stop()


if __name__ == "__main__":
    main()
