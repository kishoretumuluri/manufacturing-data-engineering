from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Task2_SQL_Analysis").getOrCreate()

df = spark.read.option("header", True).option("inferSchema", True)\
    .csv("data/maintenance_events.csv")

df.createOrReplaceTempView("maintenance_table")

result = spark.sql("""
SELECT
    SUM(cost_eur) AS total_cost,
    SUM(downtime_min) AS total_downtime,
    COUNT(event_id) AS event_count,
    SUM(CASE WHEN reason = 'Unplanned Breakdown' THEN 1 ELSE 0 END) AS unplanned_breakdowns,
    AVG(downtime_min) AS avg_downtime
FROM maintenance_table
""")

result.show()
spark.stop()
