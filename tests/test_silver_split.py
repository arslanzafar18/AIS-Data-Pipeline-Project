"""The split Silver tables as Gold uses them: one shared split function (live job and nightly rebuild) and one
reader for Gold (ships from clean positions, aircraft from non-vessel positions, nothing else)."""
from datetime import date

from pyspark.sql import functions as F

from spark import silver_source
from spark.silver_tables import SPLIT_DIR, SPLIT_TABLES, split_positions

SCHEMA = ("mmsi long, t string, latitude double, longitude double, altitude int, speedOverGround double, "
          "is_near_installation boolean, is_at_installation boolean, is_stationary boolean, inst_id long, "
          "inst_name string, inst_kind string, is_onshore boolean, dist_m double, is_aircraft boolean")
NEAR = (True, False, False, 43765, "OSEBERG A", "FIXED", False, 900.0)
FAR = (False, False, False, None, None, None, None, None)


def _silver(spark):
    base = "2026-11-30 10:00:%02d"
    rows = [(257000001, base % 0, 60.000, 2.800, None, 8.0) + NEAR + (False,),     # clean ship, near
            (257000001, base % 10, 60.0003, 2.800, None, 8.0) + NEAR + (False,),
            (257000001, base % 20, 60.0006, 2.800, None, 8.0) + NEAR + (False,),
            (257000002, base % 0, 0.0, 0.0, None, 0.0) + FAR + (False,),            # null island -> suspect
            (111257514, base % 0, 60.001, 2.801, 500, 90.0) + NEAR + (True,),       # rescue helicopter
            (992571234, base % 0, 60.002, 2.802, None, 0.0) + NEAR + (False,),      # aid to navigation
            (123456789, base % 0, 60.003, 2.803, None, 0.0) + FAR + (False,)]       # buoy / other station
    return (spark.createDataFrame(rows, SCHEMA).withColumn("event_ts", F.to_timestamp("t")).drop("t")
                 .withColumn("dt", F.to_date("event_ts")).withColumn("hour", F.hour("event_ts")))


def test_every_row_lands_in_exactly_one_split_table(spark):
    silver = _silver(spark)
    parts = split_positions(silver)
    n = {k: parts[k].count() for k in SPLIT_TABLES}
    assert (n["positions"], n["suspect_positions"], n["non_vessel_positions"]) == (3, 1, 3)
    assert n["positions"] + n["suspect_positions"] + n["non_vessel_positions"] == silver.count()
    assert n["position_installation"] == 3
    assert parts["positions"].columns == silver.columns            # Gold sees Silver's own columns, nothing renamed


def _write_split(spark, root):
    parts = split_positions(_silver(spark))
    for name in SPLIT_TABLES:
        parts[name].write.mode("overwrite").partitionBy("dt", "hour").parquet(str(root / SPLIT_DIR / name))
    return lambda rel: str(root / rel)


def test_gold_reads_ships_and_aircraft_only(spark, tmp_path):
    P = _write_split(spark, tmp_path)
    got = {r["mmsi"]: r["is_aircraft"] for r in silver_source.read_positions(spark, P).collect()}
    assert got == {257000001: False, 111257514: True}               # no suspect fix, aid to navigation or buoy
    assert silver_source.read_positions(spark, P).count() == 4      # 3 ship fixes + 1 helicopter fix


def test_day_planning_sees_both_tables(spark, tmp_path):
    P = _write_split(spark, tmp_path)
    assert set(silver_source.day_mtimes(P)) == {date(2026, 11, 30)}


def test_without_non_vessel_rows_gold_still_reads_ships(spark, tmp_path):
    ships = split_positions(_silver(spark).where(F.col("mmsi") == 257000001))["positions"]
    ships.write.partitionBy("dt", "hour").parquet(str(tmp_path / SPLIT_DIR / "positions"))
    P = lambda rel: str(tmp_path / rel)
    assert silver_source.read_positions(spark, P).where("NOT is_aircraft").count() == 3
