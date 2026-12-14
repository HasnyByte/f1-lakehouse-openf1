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


# ---------------------------------------------------------------------------
# race_story: position and gap of every driver at the end of every lap
# ---------------------------------------------------------------------------
def _last_event_per_lap(events, laps, value_cols):
    """Put each timestamped event in the lap it happened in, keep the last one per lap."""
    in_lap = (
        laps.select("session_key", "driver_number", "lap_number", "lap_start", "lap_end")
        .join(events, ["session_key", "driver_number"])
        .filter((F.col("date") >= F.col("lap_start")) & (F.col("date") < F.col("lap_end")))
    )
    newest_first = Window.partitionBy("session_key", "driver_number", "lap_number").orderBy(F.col("date").desc())
    return (
        in_lap.withColumn("_rank", F.row_number().over(newest_first))
        .filter("_rank = 1")
        .select("session_key", "driver_number", "lap_number", *value_cols)
    )


@dp.materialized_view(
    name="f1.gold.race_story",
    comment="One row per driver per lap of every Race and Sprint: position, gap to leader and interval at lap end.",
)
def race_story():
    races = (
        spark.read.table("f1.gold.dim_session")
        .filter((F.col("is_race") | F.col("is_sprint")) & F.col("round").isNotNull())
        .select("session_key", "season", "round", "meeting_name", "circuit_short_name", "session_name")
    )

    # 1. Lap time windows: a lap runs from its own start to the next lap's start.
    by_lap = Window.partitionBy("session_key", "driver_number").orderBy("lap_number")
    laps = (
        spark.read.table("f1.silver.laps")
        .drop("season")                                # season comes from dim_session
        .join(F.broadcast(races), "session_key")
        .withColumn("lap_end", F.coalesce(
            F.lead("date_start").over(by_lap),
            F.expr("timestamp_millis(unix_millis(date_start) + CAST(COALESCE(lap_duration, 300) * 1000 AS BIGINT))"),
        ))
        # events before the first lap (grid, formation lap) count towards lap 1
        .withColumn("lap_start", F.when(F.row_number().over(by_lap) == 1, F.lit("1900-01-01").cast("timestamp"))
                                  .otherwise(F.col("date_start")))
    )

    # 2. Last known position and gap inside each lap.
    position = _last_event_per_lap(
        spark.read.table("f1.silver.position").select("session_key", "driver_number", "date", "position"),
        laps, ["position"],
    )
    gaps = _last_event_per_lap(
        spark.read.table("f1.silver.intervals")
        .select("session_key", "driver_number", "date", "gap_to_leader_s", "interval_s", "is_lapped"),
        laps, ["gap_to_leader_s", "interval_s", "is_lapped"],
    )

    # 3. Position only changes on overtakes: carry the last known value forward lap by lap.
    carry_forward = by_lap.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    drivers = spark.read.table("f1.silver.drivers").select(
        "session_key", "driver_number", "name_acronym", "full_name", "team_name", "team_colour")

    return (
        laps.join(position, ["session_key", "driver_number", "lap_number"], "left")
        .join(gaps, ["session_key", "driver_number", "lap_number"], "left")
        .join(drivers, ["session_key", "driver_number"], "left")
        .withColumn("position", F.last("position", ignorenulls=True).over(carry_forward))
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "session_name", "session_key",
            "driver_number", "name_acronym", "full_name", "team_name", "team_colour",
            "lap_number", "lap_duration", "is_pit_out_lap", "is_sector_mismatch",
            "position", "gap_to_leader_s", "interval_s", "is_lapped",
        )
    )


# ---------------------------------------------------------------------------
# tyre_pace: every race lap with its tyre, plus a flag for laps that show real pace
# ---------------------------------------------------------------------------
DRY_AND_WET_COMPOUNDS = ["SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"]


@dp.materialized_view(
    name="f1.gold.tyre_pace",
    comment="One row per driver per lap of every Race and Sprint with compound, tyre age and pace vs session median. "
            "Filter is_representative = true for pace and degradation analysis.",
)
def tyre_pace():
    races = (
        spark.read.table("f1.gold.dim_session")
        .filter((F.col("is_race") | F.col("is_sprint")) & F.col("round").isNotNull())
        .select("session_key", "season", "round", "meeting_name", "circuit_short_name", "session_name")
    )

    # 1. Stints: which tyre a driver used from lap_start to lap_end. The last lap of a stint
    #    that is followed by another stint is the in-lap (driver slows down to enter the pits).
    by_stint = Window.partitionBy("session_key", "driver_number").orderBy("stint_number")
    stints = (
        spark.read.table("f1.silver.stints")
        .withColumn("has_next_stint", F.lead("stint_number").over(by_stint).isNotNull())
        .select("session_key", "driver_number", "stint_number", "compound",
                "lap_start", "lap_end", "tyre_age_at_start", "has_next_stint")
    )

    # 2. Give every lap its stint, compound and tyre age.
    laps = (
        spark.read.table("f1.silver.laps")
        .drop("season")
        .join(F.broadcast(races), "session_key")
        .join(stints, ["session_key", "driver_number"])
        .filter(F.col("lap_number").between(F.col("lap_start"), F.col("lap_end")))
        .withColumn("tyre_age_laps", F.col("tyre_age_at_start") + F.col("lap_number") - F.col("lap_start"))
        .withColumn("is_in_lap", (F.col("lap_number") == F.col("lap_end")) & F.col("has_next_stint"))
    )

    # 3. Remove laps that do not show real pace: lap 1, pit out/in laps, bad sector timing, unknown tyres.
    is_candidate = (
        (F.col("lap_number") > 1)
        & ~F.coalesce(F.col("is_pit_out_lap"), F.lit(False))
        & ~F.coalesce(F.col("is_in_lap"), F.lit(False))
        & ~F.coalesce(F.col("is_sector_mismatch"), F.lit(False))
        & F.col("lap_duration").isNotNull()
        & F.col("compound").isin(*DRY_AND_WET_COMPOUNDS)
    )
    laps = laps.withColumn("_candidate", F.coalesce(is_candidate, F.lit(False)))

    # 4. Safety car / VSC / traffic laps are much slower: drop laps > 107% of the session median.
    medians = (
        laps.filter("_candidate")
        .groupBy("session_key")
        .agg(F.percentile_approx("lap_duration", 0.5).alias("session_median_s"))
    )
    drivers = spark.read.table("f1.silver.drivers").select(
        "session_key", "driver_number", "name_acronym", "team_name", "team_colour")

    return (
        laps.join(medians, "session_key", "left")
        .join(drivers, ["session_key", "driver_number"], "left")
        .withColumn("is_representative", F.coalesce(
            F.col("_candidate") & (F.col("lap_duration") <= 1.07 * F.col("session_median_s")), F.lit(False)))
        .withColumn("pace_delta_s", F.round(F.col("lap_duration") - F.col("session_median_s"), 3))
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "session_name", "session_key",
            "driver_number", "name_acronym", "team_name", "team_colour",
            "lap_number", "stint_number", "compound", "tyre_age_laps",
            "lap_duration", "session_median_s", "pace_delta_s",
            "is_pit_out_lap", "is_in_lap", "is_representative",
        )
    )


# --------------------------------------------------------------------------------------
# season_standings: championship progress and race-day performance per driver per round
# --------------------------------------------------------------------------------------
@dp.materialized_view(
    name="f1.gold.season_standings",
    comment="One row per driver per championship round: points and standing after the Grand Prix, "
            "points scored that weekend (sprint + race), grid vs finish, and race overtakes.",
)
def season_standings():
    weekend_sessions = (
        spark.read.table("f1.gold.dim_session")
        .filter((F.col("is_race") | F.col("is_sprint")) & F.col("round").isNotNull())
    )
    grand_prix = weekend_sessions.filter("is_race").select(
        "session_key", "meeting_key", "season", "round", "meeting_name", "circuit_short_name")

    championship = spark.read.table("f1.silver.championship_drivers").select(
        "session_key", "driver_number", "points_start", "points_current", "position_current")

    # 1. Championship standing after the Grand Prix (the race closes the round).
    standings = championship.join(F.broadcast(grand_prix), "session_key").select(
        "session_key", "meeting_key", "season", "round", "meeting_name", "circuit_short_name", "driver_number",
        F.col("points_current").alias("championship_points"),
        F.col("position_current").alias("championship_position"),
    )

    # 2. Points gained this round = standing after this round - standing after the previous round.
    #    Using round-to-round differences (not per-session deltas) also captures stewards' changes
    #    applied between sessions, so the weekend points always add up to the final standings.
    by_round = Window.partitionBy("season", "driver_number").orderBy("round")
    standings = standings.withColumn(
        "weekend_points",
        F.col("championship_points") - F.coalesce(F.lag("championship_points").over(by_round), F.lit(0.0)),
    )

    # 3. Race result and starting grid. The grid may be stored under the Race or the Qualifying
    #    session depending on the source, so match it by meeting and prefer the Race one.
    result = spark.read.table("f1.silver.session_result").select(
        "session_key", "driver_number", F.col("position").alias("finish_position"),
        "number_of_laps", "dnf", "dns", "dsq")
    grid_sessions = (
        spark.read.table("f1.gold.dim_session")
        .filter(F.col("session_name").isin("Race", "Qualifying"))
        .select("session_key", "meeting_key", "session_name")
    )
    grid_preference = Window.partitionBy("meeting_key", "driver_number").orderBy(
        F.when(F.col("session_name") == "Race", 0).otherwise(1))
    grid = (
        spark.read.table("f1.silver.starting_grid")
        .select("session_key", "driver_number", "position")
        .join(F.broadcast(grid_sessions), "session_key")
        .withColumn("_pick", F.row_number().over(grid_preference))
        .filter("_pick = 1")
        .select("meeting_key", "driver_number", F.col("position").alias("grid_position"))
    )

    # 4. Overtakes in the Grand Prix: made (as the overtaking driver) and lost (as the overtaken driver).
    overtakes = spark.read.table("f1.silver.overtakes")
    made = (overtakes.groupBy("session_key", F.col("overtaking_driver_number").alias("driver_number"))
            .agg(F.count("*").alias("overtakes_made")))
    lost = (overtakes.groupBy("session_key", F.col("overtaken_driver_number").alias("driver_number"))
            .agg(F.count("*").alias("overtakes_lost")))

    drivers = spark.read.table("f1.silver.drivers").select(
        "session_key", "driver_number", "name_acronym", "full_name", "team_name", "team_colour")

    return (
        standings
        .join(result, ["session_key", "driver_number"], "left")
        .join(grid, ["meeting_key", "driver_number"], "left")
        .join(made, ["session_key", "driver_number"], "left")
        .join(lost, ["session_key", "driver_number"], "left")
        .join(drivers, ["session_key", "driver_number"], "left")
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "session_key",
            "driver_number", "name_acronym", "full_name", "team_name", "team_colour",
            "grid_position", "finish_position",
            (F.col("grid_position") - F.col("finish_position")).alias("positions_gained"),
            "number_of_laps", "dnf", "dns", "dsq",
            "weekend_points", "championship_points", "championship_position",
            F.coalesce(F.col("overtakes_made"), F.lit(0)).alias("overtakes_made"),
            F.coalesce(F.col("overtakes_lost"), F.lit(0)).alias("overtakes_lost"),
        )
    )