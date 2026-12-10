# Silver layer: typed, de-duplicated and validated OpenF1 data for every non-telemetry endpoint.

# For each endpoint, SPECS defines:
#   columns    -> target data type of every field (bronze stores everything as strings)
#   keys       -> natural key used to remove duplicates
#   drop_rules -> row is unusable: dropped from silver, kept in f1.silver.quarantine
#   warn_rules -> row is suspicious: kept in silver, logged in f1.silver.quarantine as 'warn'
# 

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructType

YEAR_LEVEL = ["meetings", "sessions"]

_SESSION_KEYS = {"session_key": "INT", "meeting_key": "INT"}
_DRIVER = {"driver_number": "INT"}

# --------------------------------------------------------------------------
# Silver specs: target types, natural key (for dedup), and data-quality rules.
#   drop_rules -> row is unusable: dropped from silver, kept in quarantine
#   warn_rules -> row is suspicious: kept in silver, logged in quarantine as 'warn'
# Bronze stores every value as a string, so all typing happens here.
# --------------------------------------------------------------------------
SPECS: dict[str, dict] = {
    "meetings": {
        "columns": {"meeting_key": "INT", "meeting_name": "STRING", "meeting_official_name": "STRING",
                    "circuit_key": "INT", "circuit_short_name": "STRING", "country_code": "STRING",
                    "country_name": "STRING", "location": "STRING", "date_start": "TIMESTAMP",
                    "date_end": "TIMESTAMP", "gmt_offset": "STRING", "year": "INT", "is_cancelled": "BOOLEAN"},
        "keys": ["meeting_key"],
        "drop_rules": {"meeting_key_present": "meeting_key IS NOT NULL"},
    },
    "sessions": {
        "columns": {**_SESSION_KEYS, "session_name": "STRING", "session_type": "STRING",
                    "circuit_key": "INT", "circuit_short_name": "STRING", "country_name": "STRING",
                    "location": "STRING", "date_start": "TIMESTAMP", "date_end": "TIMESTAMP",
                    "gmt_offset": "STRING", "year": "INT", "is_cancelled": "BOOLEAN"},
        "keys": ["session_key"],
        "drop_rules": {"session_key_present": "session_key IS NOT NULL"},
        "warn_rules": {"ends_after_start": "date_end IS NULL OR date_start IS NULL OR date_end > date_start"},
    },
    "drivers": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "full_name": "STRING", "first_name": "STRING",
                    "last_name": "STRING", "broadcast_name": "STRING", "name_acronym": "STRING",
                    "team_name": "STRING", "team_colour": "STRING", "headshot_url": "STRING"},
        "keys": ["session_key", "driver_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL"},
    },
    "laps": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "lap_number": "INT", "date_start": "TIMESTAMP",
                    "lap_duration": "DOUBLE", "duration_sector_1": "DOUBLE", "duration_sector_2": "DOUBLE",
                    "duration_sector_3": "DOUBLE", "i1_speed": "INT", "i2_speed": "INT", "st_speed": "INT",
                    "is_pit_out_lap": "BOOLEAN", "segments_sector_1": "ARRAY<INT>",
                    "segments_sector_2": "ARRAY<INT>", "segments_sector_3": "ARRAY<INT>"},
        "keys": ["session_key", "driver_number", "lap_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND lap_number IS NOT NULL",
                       "lap_number_positive": "lap_number >= 1",
                       "lap_duration_positive": "lap_duration IS NULL OR lap_duration > 0"},
        "warn_rules": {"sectors_add_up_to_lap": "lap_duration IS NULL OR duration_sector_1 IS NULL OR duration_sector_2 IS NULL "
                                         "OR duration_sector_3 IS NULL OR abs(duration_sector_1 + duration_sector_2 "
                                         "+ duration_sector_3 - lap_duration) < 0.1"},
    },
    "pit": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "lap_number": "INT", "date": "TIMESTAMP",
                    "lane_duration": "DOUBLE", "stop_duration": "DOUBLE", "pit_duration": "DOUBLE"},
        "keys": ["session_key", "driver_number", "date"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL"},
        "warn_rules": {"stop_shorter_than_lane": "stop_duration IS NULL OR lane_duration IS NULL OR stop_duration <= lane_duration"},
    },
    "stints": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "stint_number": "INT", "compound": "STRING",
                    "lap_start": "INT", "lap_end": "INT", "tyre_age_at_start": "INT"},
        "keys": ["session_key", "driver_number", "stint_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND stint_number IS NOT NULL"},
        "warn_rules": {"lap_range_ordered": "lap_start IS NULL OR lap_end IS NULL OR lap_end >= lap_start - 1",
                       "known_compound": "compound IN ('SOFT','MEDIUM','HARD','INTERMEDIATE','WET','UNKNOWN','TEST_UNKNOWN')"},
    },
    "position": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "date": "TIMESTAMP", "position": "INT"},
        "keys": ["session_key", "driver_number", "date"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL",
                       "position_in_range": "position BETWEEN 1 AND 30"},
    },
    "intervals": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "date": "TIMESTAMP",
                    "gap_to_leader": "STRING", "interval": "STRING"},   # numbers OR text like "+1 LAP"
        "keys": ["session_key", "driver_number", "date"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL"},
    },
    "race_control": {
        "columns": {**_SESSION_KEYS, "date": "TIMESTAMP", "category": "STRING", "flag": "STRING",
                    "message": "STRING", "scope": "STRING", "sector": "INT", "driver_number": "INT",
                    "lap_number": "INT", "qualifying_phase": "INT"},
        "keys": ["session_key", "date", "category", "message"],   # no natural id in the source
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND date IS NOT NULL"},
    },
    "weather": {
        "columns": {**_SESSION_KEYS, "date": "TIMESTAMP", "air_temperature": "DOUBLE",
                    "track_temperature": "DOUBLE", "humidity": "DOUBLE", "pressure": "DOUBLE",
                    "rainfall": "DOUBLE", "wind_direction": "INT", "wind_speed": "DOUBLE"},
        "keys": ["session_key", "date"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND date IS NOT NULL"},
        "warn_rules": {"humidity_pct": "humidity IS NULL OR humidity BETWEEN 0 AND 100",
                       "track_temp_plausible": "track_temperature IS NULL OR track_temperature BETWEEN -10 AND 80"},
    },
    "session_result": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "position": "INT", "number_of_laps": "INT",
                    "dnf": "BOOLEAN", "dns": "BOOLEAN", "dsq": "BOOLEAN",
                    "duration": "STRING", "gap_to_leader": "STRING"},   # arrays (Q1-Q3) in qualifying
        "keys": ["session_key", "driver_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL"},
    },
    "starting_grid": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "position": "INT", "lap_duration": "DOUBLE"},
        "keys": ["session_key", "driver_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL"},
    },
    "overtakes": {
        "columns": {**_SESSION_KEYS, "date": "TIMESTAMP", "overtaking_driver_number": "INT",
                    "overtaken_driver_number": "INT", "position": "INT"},
        "keys": ["session_key", "date", "overtaking_driver_number", "overtaken_driver_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND date IS NOT NULL"},
        "warn_rules": {"different_drivers": "overtaking_driver_number IS NULL OR overtaken_driver_number IS NULL "
                                                "OR overtaking_driver_number <> overtaken_driver_number"},
    },
    "team_radio": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "date": "TIMESTAMP", "recording_url": "STRING"},
        "keys": ["session_key", "driver_number", "date"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL AND date IS NOT NULL"},
    },
    "championship_drivers": {
        "columns": {**_SESSION_KEYS, **_DRIVER, "points_start": "DOUBLE", "points_current": "DOUBLE",
                    "position_start": "INT", "position_current": "INT"},
        "keys": ["session_key", "driver_number"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND driver_number IS NOT NULL"},
        "warn_rules": {"points_not_decreasing": "points_start IS NULL OR points_current >= points_start"},
    },
    "championship_teams": {
        "columns": {**_SESSION_KEYS, "team_name": "STRING", "points_start": "DOUBLE",
                    "points_current": "DOUBLE", "position_start": "INT", "position_current": "INT"},
        "keys": ["session_key", "team_name"],
        "drop_rules": {"keys_present": "session_key IS NOT NULL AND team_name IS NOT NULL"},
        "warn_rules": {"points_not_decreasing": "points_start IS NULL OR points_current >= points_start"},
    },
}

# Reusable transformation steps
def cast_column(df, name, sql_type):
    """Turn one bronze string column into its target type. Bad values become NULL, never an error."""
    if name not in df.columns:                       # field never present in any file yet
        return F.lit(None).cast(sql_type).alias(name)
    source_type = df.schema[name].dataType
    if sql_type.startswith("ARRAY"):
        if isinstance(source_type, StringType):      # array stored as JSON text
            return F.from_json(F.col(name), sql_type).alias(name)
        return F.expr(f"try_cast(`{name}` AS {sql_type})").alias(name)
    if sql_type == "STRING" and isinstance(source_type, (ArrayType, StructType)):
        return F.to_json(F.col(name)).alias(name)    # mixed shapes (e.g. qualifying durations): keep JSON text
    return F.expr(f"try_cast(`{name}` AS {sql_type})").alias(name)


def typed_and_deduped(endpoint):
    """Read bronze, cast every column, add derived columns, keep the newest row per natural key."""
    spec = SPECS[endpoint]
    bronze = spark.read.table(f"f1.bronze.{endpoint}")

    columns = [cast_column(bronze, name, sql_type) for name, sql_type in spec["columns"].items()]
    if endpoint not in YEAR_LEVEL:                   # session-level files carry the season in the folder name
        columns.append(F.col("year").cast("INT").alias("season"))
    df = bronze.select(*columns, "_source_file", "_file_modified_at")

    if endpoint == "intervals":                      # gap is a number, or text such as "+1 LAP"
        df = (df.withColumn("is_lapped", F.coalesce(F.col("gap_to_leader").contains("LAP"), F.lit(False)))
                .withColumn("gap_to_leader_s", F.expr("try_cast(gap_to_leader AS DOUBLE)"))
                .withColumn("interval_s", F.expr("try_cast(`interval` AS DOUBLE)")))
    if endpoint == "laps":                           # explicit flag so gold marts can filter bad timing
        sector_sum = F.col("duration_sector_1") + F.col("duration_sector_2") + F.col("duration_sector_3")
        df = df.withColumn("is_sector_mismatch",
                           F.coalesce(F.abs(sector_sum - F.col("lap_duration")) >= 0.1, F.lit(False)))
    if endpoint == "session_result":                 # race duration in seconds (NULL for qualifying arrays)
        df = df.withColumn("duration_s", F.expr("try_cast(duration AS DOUBLE)"))

    latest_first = Window.partitionBy(*spec["keys"]).orderBy(F.col("_file_modified_at").desc())
    return (df.withColumn("_row_rank", F.row_number().over(latest_first))
              .filter("_row_rank = 1")
              .drop("_row_rank"))


def broken_rules(rules):
    """Array with the names of the rules a row breaks. A rule that evaluates to NULL counts as broken."""
    checks = [F.when(~F.coalesce(F.expr(condition), F.lit(False)), F.lit(name)) for name, condition in rules.items()]
    return F.filter(F.array(*checks), lambda rule: rule.isNotNull())

# Table definitions
def define_typed_view(endpoint):
    @dp.temporary_view(name=f"typed_{endpoint}")
    def typed_view():
        return typed_and_deduped(endpoint)


def define_silver_table(endpoint):
    spec = SPECS[endpoint]
    warn_rules = spec.get("warn_rules")

    def with_warnings(fn):
        return dp.expect_all(warn_rules)(fn) if warn_rules else fn

    @dp.materialized_view(
        name=f"f1.silver.{endpoint}",
        comment=f"Typed, de-duplicated OpenF1 /{endpoint} data.",
    )
    @dp.expect_all_or_drop(spec["drop_rules"])
    @with_warnings
    def silver_table():
        df = spark.read.table(f"typed_{endpoint}")
        if endpoint == "sessions":                   # flag pre-season testing so analytics can exclude it
            meetings = spark.read.table("typed_meetings").select("meeting_key", "meeting_name")
            df = (df.join(meetings, "meeting_key", "left")
                    .withColumn("is_testing",
                                F.coalesce(F.lower("meeting_name").contains("testing"), F.lit(False))))
        return df


for endpoint in SPECS:
    define_typed_view(endpoint)
    define_silver_table(endpoint)


@dp.materialized_view(
    name="f1.silver.quarantine",
    comment="Data-quality log for all endpoints. severity='drop': row removed from silver. "
            "severity='warn': row kept in silver but flagged.",
)
def quarantine():
    logged = []
    for endpoint, spec in SPECS.items():
        typed = spark.read.table(f"typed_{endpoint}")
        checked = (typed
                   .withColumn("_drop_failed", broken_rules(spec["drop_rules"]))
                   .withColumn("_warn_failed", broken_rules(spec.get("warn_rules") or {"none": "TRUE"})))
        logged.append(
            checked
            .withColumn("severity", F.when(F.size("_drop_failed") > 0, F.lit("drop"))
                                     .when(F.size("_warn_failed") > 0, F.lit("warn")))
            .filter(F.col("severity").isNotNull())
            .select(
                F.lit(endpoint).alias("endpoint"),
                "severity",
                F.when(F.col("severity") == "drop", F.col("_drop_failed"))
                 .otherwise(F.col("_warn_failed")).alias("failed_rules"),
                F.to_json(F.struct(*spec["columns"].keys())).alias("record_json"),
                "_source_file",
            )
        )
    return reduce(lambda left, right: left.unionByName(right), logged)