# Bronze layer: raw OpenF1 records loaded from the landing Volume, one table per endpoint.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_ROOT = "/Volumes/f1/raw/landing"

# Files written once per session -> streaming tables (Auto Loader reads only new files).
SESSION_ENDPOINTS = [
    "drivers", "laps", "pit", "stints", "position", "intervals", "race_control",
    "weather", "session_result", "starting_grid", "overtakes", "team_radio",
    "championship_drivers", "championship_teams",
]

# Files re-written on every extraction run -> materialized views (re-read in full).
SNAPSHOT_ENDPOINTS = ["meetings", "sessions"]


def add_lineage(df):
    """Record where each row came from and when it was loaded."""
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def define_streaming_bronze(endpoint):
    @dp.table(
        name=f"f1.bronze.{endpoint}",
        comment=f"Raw OpenF1 /{endpoint} records. All values kept as strings, plus file lineage columns.",
    )
    def bronze_table():
        return add_lineage(
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.partitionColumns", "year")
            .option("rescuedDataColumn", "_rescued_data")
            .load(f"{LANDING_ROOT}/{endpoint}/")
        )


def define_snapshot_bronze(endpoint):
    @dp.materialized_view(
        name=f"f1.bronze.{endpoint}",
        comment=f"Raw OpenF1 /{endpoint} records, re-read in full on every update.",
    )
    def bronze_table():
        return add_lineage(
            spark.read.format("json")
            .option("primitivesAsString", "true")      # keep every value as a string
            .option("recursiveFileLookup", "true")     # `year` is already a field in these records
            .load(f"{LANDING_ROOT}/{endpoint}/")
        )


for endpoint in SESSION_ENDPOINTS:
    define_streaming_bronze(endpoint)

for endpoint in SNAPSHOT_ENDPOINTS:
    define_snapshot_bronze(endpoint)