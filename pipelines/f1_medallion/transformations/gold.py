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
            "session_name",                            # e.g. Race, Sprint, Qualifying, Practice 1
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


# ---------------------------------------------------------------------------
# season_standings: championship progress and race-day performance per driver per round
# ---------------------------------------------------------------------------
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
        .select("session_key", "driver_number", "position")   # silver also has meeting_key: avoid a duplicate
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

    # 5. Driver names. First choice: the driver row of this Grand Prix (correct team after mid-season moves).
    #    Fallback: the driver's latest row in the same season, because championship_drivers also lists
    #    drivers who did not race that round (replaced, injured, banned) and they have no row for it.
    drivers = spark.read.table("f1.silver.drivers").select(
        "session_key", "driver_number", "name_acronym", "full_name", "team_name", "team_colour")
    session_season = spark.read.table("f1.gold.dim_session").select("session_key", "season", "date_start")
    latest_in_season = Window.partitionBy("season", "driver_number").orderBy(F.col("date_start").desc())
    season_drivers = (
        drivers.join(F.broadcast(session_season), "session_key")
        .withColumn("_pick", F.row_number().over(latest_in_season))
        .filter("_pick = 1")
        .select("season", "driver_number",
                F.col("name_acronym").alias("season_name_acronym"),
                F.col("full_name").alias("season_full_name"),
                F.col("team_name").alias("season_team_name"),
                F.col("team_colour").alias("season_team_colour"))
    )

    return (
        standings
        .join(result, ["session_key", "driver_number"], "left")
        .join(grid, ["meeting_key", "driver_number"], "left")
        .join(made, ["session_key", "driver_number"], "left")
        .join(lost, ["session_key", "driver_number"], "left")
        .join(drivers, ["session_key", "driver_number"], "left")
        .join(season_drivers, ["season", "driver_number"], "left")
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "session_key", "driver_number",
            # Last resort: one label per driver number, never one shared "unknown" bucket.
            F.coalesce("name_acronym", "season_name_acronym",
                       F.concat(F.lit("#"), F.col("driver_number").cast("string"))).alias("name_acronym"),
            F.coalesce("full_name", "season_full_name",
                       F.concat(F.lit("Driver #"), F.col("driver_number").cast("string"))).alias("full_name"),
            F.coalesce("team_name", "season_team_name").alias("team_name"),
            F.coalesce("team_colour", "season_team_colour").alias("team_colour"),
            "grid_position", "finish_position",
            (F.col("grid_position") - F.col("finish_position")).alias("positions_gained"),
            "number_of_laps", "dnf", "dns", "dsq",
            "weekend_points", "championship_points", "championship_position",
            F.coalesce(F.col("overtakes_made"), F.lit(0)).alias("overtakes_made"),
            F.coalesce(F.col("overtakes_lost"), F.lit(0)).alias("overtakes_lost"),
        )
    )


# ---------------------------------------------------------------------------
# race_conditions: weather summary and race-control incidents per race
# ---------------------------------------------------------------------------
def _count_if(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


@dp.materialized_view(
    name="f1.gold.race_conditions",
    comment="One row per Race and Sprint: weather summary, wet-tyre usage and race-control incidents "
            "(safety cars, VSC, red flags, penalties, track-limit deletions).",
)
def race_conditions():
    races = (
        spark.read.table("f1.gold.dim_session")
        .filter((F.col("is_race") | F.col("is_sprint")) & F.col("round").isNotNull())
        .select("session_key", "season", "round", "meeting_name", "circuit_short_name",
                "country_name", "session_name", "date_start")
    )

    # 1. Weather. Track temperatures outside -10..80 C are sensor errors (found in silver): set them to NULL.
    weather = (
        spark.read.table("f1.silver.weather")
        .withColumn("track_temperature",
                    F.when(F.col("track_temperature").between(-10, 80), F.col("track_temperature")))
        .groupBy("session_key")
        .agg(
            F.round(F.avg("air_temperature"), 1).alias("air_temp_avg_c"),
            F.round(F.avg("track_temperature"), 1).alias("track_temp_avg_c"),
            F.max("track_temperature").alias("track_temp_max_c"),
            F.round(F.avg("humidity"), 1).alias("humidity_avg_pct"),
            F.round(F.avg("wind_speed"), 1).alias("wind_speed_avg_ms"),
            F.round(100 * F.avg((F.col("rainfall") > 0).cast("int")), 1).alias("rain_time_pct"),
        )
    )

    # 2. Race control messages. Patterns come from profiling the real messages:
    #    a safety car is "SAFETY CAR DEPLOYED"; a VSC appears as two different texts.
    #    Flags and safety cars after the chequered flag are not race incidents (e.g. a red flag
    #    to close the track after the finish), so they are only counted before it.
    #    Penalties are counted all session long because stewards often decide after the finish.
    race_control = spark.read.table("f1.silver.race_control")
    chequered = (
        race_control.filter(F.col("flag") == "CHEQUERED")
        .groupBy("session_key")
        .agg(F.min("date").alias("chequered_at"))
    )
    message = F.col("message")
    in_race = F.col("chequered_at").isNull() | (F.col("date") <= F.col("chequered_at"))
    incidents = (
        race_control.join(chequered, "session_key", "left")
        .groupBy("session_key")
        .agg(
            _count_if(in_race & (message == "SAFETY CAR DEPLOYED")).alias("safety_cars"),
            _count_if(in_race & message.isin("VIRTUAL SAFETY CAR DEPLOYED", "VSC DEPLOYED")).alias("virtual_safety_cars"),
            _count_if(in_race & (F.col("flag") == "RED")).alias("red_flags"),
            _count_if(in_race & F.col("flag").isin("YELLOW", "DOUBLE YELLOW")).alias("yellow_flags"),
            _count_if(in_race & (F.col("flag") == "BLACK AND WHITE")).alias("black_and_white_flags"),
            _count_if(message.contains("PENALTY FOR CAR")).alias("penalties"),
            _count_if(message.contains("DELETED") & message.contains("TRACK LIMITS")).alias("track_limit_deletions"),
        )
    )

    # 3. Share of laps driven on intermediate or wet tyres: the clearest sign of a wet race.
    tyres = (
        spark.read.table("f1.gold.tyre_pace")
        .groupBy("session_key")
        .agg(F.round(100 * F.avg(F.col("compound").isin("INTERMEDIATE", "WET").cast("int")), 1)
             .alias("wet_tyre_lap_pct"))
    )

    incident_cols = ["safety_cars", "virtual_safety_cars", "red_flags", "yellow_flags",
                     "black_and_white_flags", "penalties", "track_limit_deletions"]
    return (
        races.join(weather, "session_key", "left")
        .join(incidents, "session_key", "left")
        .join(tyres, "session_key", "left")
        .fillna(0, subset=incident_cols)
        .withColumn("is_wet_race", F.coalesce(F.col("wet_tyre_lap_pct") >= 10, F.lit(False)))
        .withColumn("neutralisations", F.col("safety_cars") + F.col("virtual_safety_cars") + F.col("red_flags"))
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "country_name", "session_name",
            "session_key", "date_start",
            "air_temp_avg_c", "track_temp_avg_c", "track_temp_max_c", "humidity_avg_pct",
            "wind_speed_avg_ms", "rain_time_pct", "wet_tyre_lap_pct", "is_wet_race",
            *incident_cols, "neutralisations",
        )
    )


# ---------------------------------------------------------------------------
# telemetry_compare: car telemetry on each driver's fastest lap (Qualifying and Race)
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name="f1.gold.telemetry_compare",
    comment="Telemetry samples (~3.7 Hz) on every driver's fastest clean lap in Qualifying and Race, "
            "with distance along the lap so drivers can be overlaid, plus track position (x, y).",
    cluster_by=["session_key", "driver_number"],
)
def telemetry_compare():
    sessions = (
        spark.read.table("f1.gold.dim_session")
        .filter(F.col("session_name").isin("Qualifying", "Race") & F.col("round").isNotNull())
        .select("session_key", "season", "round", "meeting_name", "circuit_short_name", "session_name")
    )

    # 1. Fastest clean lap per driver per session, with its start and end time.
    fastest_first = Window.partitionBy("session_key", "driver_number").orderBy("lap_duration")
    fastest = (
        spark.read.table("f1.silver.laps")
        .drop("season")
        .join(F.broadcast(sessions), "session_key")
        .filter(F.col("lap_duration").isNotNull() & F.col("date_start").isNotNull()
                & ~F.coalesce(F.col("is_pit_out_lap"), F.lit(False))
                & ~F.coalesce(F.col("is_sector_mismatch"), F.lit(False)))
        .withColumn("_rank", F.row_number().over(fastest_first))
        .filter("_rank = 1")
        .withColumn("lap_end", F.expr(
            "timestamp_millis(unix_millis(date_start) + CAST(lap_duration * 1000 AS BIGINT))"))
        .select("session_key", "driver_number", "season", "round", "meeting_name", "circuit_short_name",
                "session_name", "lap_number", "lap_duration", F.col("date_start").alias("lap_start"), "lap_end")
    )
    lap_windows = F.broadcast(fastest.select("session_key", "driver_number", "lap_start", "lap_end"))

    # 2. Read only the telemetry inside those laps (a few thousand laps out of ~240M rows).
    def in_fastest_lap(table, columns):
        return (
            spark.read.table(table)
            .select("session_key", "driver_number", "date", *columns)
            .join(lap_windows, ["session_key", "driver_number"])
            .filter((F.col("date") >= F.col("lap_start")) & (F.col("date") <= F.col("lap_end")))
            .drop("lap_start", "lap_end")
        )

    car = in_fastest_lap("f1.silver.car_data", ["speed", "throttle", "brake", "n_gear", "rpm", "drs"])
    location = in_fastest_lap("f1.silver.location", ["x", "y"])

    # 3. car_data and location are sampled at different moments: merge both into one timeline
    #    and give every car_data sample the last known x/y.
    by_time = Window.partitionBy("session_key", "driver_number").orderBy("date")
    so_far = by_time.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    samples = (
        car.withColumn("_is_car", F.lit(True))
        .unionByName(location.withColumn("_is_car", F.lit(False)), allowMissingColumns=True)
        .withColumn("x", F.last("x", ignorenulls=True).over(so_far))
        .withColumn("y", F.last("y", ignorenulls=True).over(so_far))
        .filter("_is_car")
    )

    # 4. Distance along the lap = running sum of speed x time between samples,
    #    so two drivers can be compared at the same point of the track.
    seconds_since_previous = F.coalesce(
        (F.expr("unix_micros(date)") - F.lag(F.expr("unix_micros(date)")).over(by_time)) / 1e6, F.lit(0.0))
    samples = (
        samples
        .withColumn("_dt_s", seconds_since_previous)
        .withColumn("distance_m", F.round(F.sum(F.col("speed") / 3.6 * F.col("_dt_s")).over(so_far), 1))
        .withColumn("lap_time_s", F.round(F.sum("_dt_s").over(so_far), 3))
        # gear values outside 0..8 are sensor noise (8,437 rows found in silver)
        .withColumn("n_gear", F.when(F.col("n_gear").between(0, 8), F.col("n_gear")))
    )

    drivers = spark.read.table("f1.silver.drivers").select(
        "session_key", "driver_number", "name_acronym", "team_name", "team_colour")

    return (
        samples
        .join(F.broadcast(fastest.drop("lap_start", "lap_end")), ["session_key", "driver_number"])
        .join(drivers, ["session_key", "driver_number"], "left")
        .select(
            "season", "round", "meeting_name", "circuit_short_name", "session_name", "session_key",
            "driver_number", "name_acronym", "team_name", "team_colour", "lap_number", "lap_duration",
            "date", "lap_time_s", "distance_m",
            "speed", "throttle", "brake", "n_gear", "rpm", "drs", "x", "y",
        )
    )