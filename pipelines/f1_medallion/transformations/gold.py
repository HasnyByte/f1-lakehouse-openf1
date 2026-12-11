"""Gold layer: analytics-ready tables (marts) for the AI/BI dashboards."""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="f1.gold.dim_session",
    comment="One row per session with meeting, circuit, season and championship round number.",
)
def dim_session():
    sessions = spark.read.table("f1.silver.sessions")

    # Round number = order of race weekends within a season (testing and cancelled events excluded).
    race_weekends = (
        sessions
        .filter(~F.col("is_testing") & ~F.coalesce(F.col("is_cancelled"), F.lit(False)))
        .groupBy("year", "meeting_key")
        .agg(F.min("date_start").alias("weekend_start"))
    )
    rounds = race_weekends.withColumn(
        "round",
        F.row_number().over(Window.partitionBy("year").orderBy("weekend_start", "meeting_key")),
    ).select("meeting_key", "round")

    return (
        sessions
        .join(rounds, "meeting_key", "left")          # testing sessions keep round = NULL
        .select(
            "session_key",
            "meeting_key",
            F.col("year").alias("season"),
            "round",
            "meeting_name",
            "circuit_short_name",
            "country_name",
            "session_name",
            "session_type",
            "date_start",
            "date_end",
            "is_testing",
            F.coalesce(F.col("is_cancelled"), F.lit(False)).alias("is_cancelled"),
            (F.col("session_name") == "Race").alias("is_race"),
            (F.col("session_name") == "Sprint").alias("is_sprint"),
        )
    )