# Silver layer: typed, de-duplicated and validated OpenF1 laps.

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

KEYS = ["session_key", "driver_number", "lap_number"]


def to_int_array(df, column):
    # Bronze may store the array as JSON text or as an array of strings; return ARRAY<INT> either way.
    if isinstance(df.schema[column].dataType, StringType):
        return F.from_json(F.col(column), "ARRAY<INT>").alias(column)
    return F.col(column).cast("ARRAY<INT>").alias(column)


@dp.materialized_view(
    name="f1.silver.laps",
    comment="One row per driver per lap per session, with proper data types.",
    cluster_by=["session_key", "driver_number"],
)
@dp.expect_all_or_drop({
    "keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND lap_number IS NOT NULL",
    "lap_number_positive": "lap_number >= 1",
    "lap_duration_positive": "lap_duration IS NULL OR lap_duration > 0",
})
@dp.expect(
    "sectors_add_up_to_lap",
    "lap_duration IS NULL OR duration_sector_1 IS NULL OR duration_sector_2 IS NULL OR duration_sector_3 IS NULL "
    "OR abs(duration_sector_1 + duration_sector_2 + duration_sector_3 - lap_duration) < 0.1",
)
def silver_laps():
    bronze = spark.read.table("f1.bronze.laps")

    # 1. Cast strings to real types. try_cast returns NULL for a bad value instead of failing the pipeline.
    typed = bronze.select(
        F.expr("try_cast(session_key AS INT)").alias("session_key"),
        F.expr("try_cast(meeting_key AS INT)").alias("meeting_key"),
        F.expr("try_cast(driver_number AS INT)").alias("driver_number"),
        F.expr("try_cast(lap_number AS INT)").alias("lap_number"),
        F.expr("try_cast(date_start AS TIMESTAMP)").alias("date_start"),
        F.expr("try_cast(lap_duration AS DOUBLE)").alias("lap_duration"),
        F.expr("try_cast(duration_sector_1 AS DOUBLE)").alias("duration_sector_1"),
        F.expr("try_cast(duration_sector_2 AS DOUBLE)").alias("duration_sector_2"),
        F.expr("try_cast(duration_sector_3 AS DOUBLE)").alias("duration_sector_3"),
        F.expr("try_cast(i1_speed AS INT)").alias("i1_speed"),
        F.expr("try_cast(i2_speed AS INT)").alias("i2_speed"),
        F.expr("try_cast(st_speed AS INT)").alias("st_speed"),
        F.expr("try_cast(is_pit_out_lap AS BOOLEAN)").alias("is_pit_out_lap"),
        to_int_array(bronze, "segments_sector_1"),
        to_int_array(bronze, "segments_sector_2"),
        to_int_array(bronze, "segments_sector_3"),
        F.col("year").cast("INT").alias("season"),
        "_source_file",
        "_file_modified_at",
    )

    # 2. De-duplicate: keep one row per key, preferring the most recently written file.
    latest_first = Window.partitionBy(*KEYS).orderBy(F.col("_file_modified_at").desc())
    return (
        typed.withColumn("_row_rank", F.row_number().over(latest_first))
        .filter("_row_rank = 1")
        .drop("_row_rank")
    )