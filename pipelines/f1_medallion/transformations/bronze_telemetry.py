# Bronze telemetry: raw car_data and location samples (~3.7 Hz per car), all strings.
#       Same pattern as bronze.py, kept in its own file because these two tables hold
#       ~240M rows: the heaviest part of the pipeline, easy to find and to reason about.
#       Landing layout: {endpoint}/year=YYYY/session_key=K/driver_number=D/part-NNN.json.gz

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = "/Volumes/f1/raw/landing"
TELEMETRY_ENDPOINTS = ["car_data", "location"]


def add_lineage(df):
    # Record which file each row came from and when it was loaded.
    return (df.withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
              .withColumn("_ingested_at", F.current_timestamp()))


def define_telemetry_bronze(endpoint):
    @dp.table(
        name=f"f1.bronze.{endpoint}",
        comment=f"Raw OpenF1 /{endpoint} telemetry (all strings) with file lineage columns.",
    )
    def bronze_table():
        return add_lineage(
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "false")      # keep every value as a string
            .option("cloudFiles.partitionColumns", "year")       # season from .../year=YYYY/...
            .option("rescuedDataColumn", "_rescued_data")
            .load(f"{LANDING}/{endpoint}/")
        )


for endpoint in TELEMETRY_ENDPOINTS:
    define_telemetry_bronze(endpoint)