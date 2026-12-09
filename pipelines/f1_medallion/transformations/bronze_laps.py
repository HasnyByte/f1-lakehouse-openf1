# Bronze layer: raw OpenF1 /laps records loaded from the landing Volume.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = "/Volumes/f1/raw/landing/laps/"


@dp.table(
    name="f1.bronze.laps",
    comment="Raw OpenF1 /laps records. All values kept as strings, plus file lineage columns.",
)
def bronze_laps():
    return (
        spark.readStream.format("cloudFiles")                  # Auto Loader
        .option("cloudFiles.format", "json")                   # source files are JSON (gzip handled automatically)
        .option("cloudFiles.inferColumnTypes", "false")        # keep every value as a string
        .option("cloudFiles.partitionColumns", "year")         # take only `year` from the folder names
        .option("rescuedDataColumn", "_rescued_data")          # anything that does not fit is kept here, never lost
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))                 # which file the row came from
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())                       # when bronze loaded it
    )