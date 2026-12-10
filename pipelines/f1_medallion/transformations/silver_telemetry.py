"""Silver telemetry: typed car_data and location samples.

Differences from silver.py, all because of size (~240M rows):
  * Streaming table, not materialized view: each run only types the NEW bronze rows,
    instead of recomputing 240M rows every time.
  * No de-duplication: every landing file is written once and Auto Loader reads each
    file once, so bronze has no duplicates to remove. A dedup here would need a huge
    streaming state for no benefit.
  * No quarantine table: dropped rows are counted in the pipeline's expectation metrics.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

_KEYS = {"session_key": "INT", "meeting_key": "INT", "driver_number": "INT", "date": "TIMESTAMP"}

TELEMETRY_SPECS = {
    "car_data": {
        "columns": {**_KEYS, "speed": "INT", "rpm": "INT", "n_gear": "INT",
                    "throttle": "INT", "brake": "INT", "drs": "INT"},
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL"},
        "warn_rules": {"speed_plausible": "speed IS NULL OR speed BETWEEN 0 AND 400",
                       "gear_in_range": "n_gear IS NULL OR n_gear BETWEEN 0 AND 8"},
    },
    "location": {
        "columns": {**_KEYS, "x": "INT", "y": "INT", "z": "INT"},
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL"},
    },
}


def define_telemetry_silver(endpoint):
    spec = TELEMETRY_SPECS[endpoint]
    warn_rules = spec.get("warn_rules")

    def with_warnings(fn):
        return dp.expect_all(warn_rules)(fn) if warn_rules else fn

    @dp.table(
        name=f"f1.silver.{endpoint}",
        comment=f"Typed OpenF1 /{endpoint} telemetry (~3.7 Hz per car).",
        cluster_by=["session_key", "driver_number"],     # queries filter on one session/driver
    )
    @dp.expect_all_or_drop(spec["drop_rules"])
    @with_warnings
    def silver_table():
        bronze = spark.readStream.table(f"f1.bronze.{endpoint}")
        typed = [F.expr(f"try_cast(`{name}` AS {sql_type})").alias(name)
                 for name, sql_type in spec["columns"].items()]
        return bronze.select(*typed,
                             F.col("year").cast("INT").alias("season"),
                             "_source_file")


for endpoint in TELEMETRY_SPECS:
    define_telemetry_silver(endpoint)