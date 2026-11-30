"""scripts/reconcile_silver_v2.py: passes when the split holds exactly Silver's rows, names the day when it does not."""
import importlib.util, pathlib

from pyspark.sql import functions as F

from spark.silver_tables import SPLIT_DIR, SPLIT_TABLES, split_positions

_spec = importlib.util.spec_from_file_location(
    "reconcile", pathlib.Path(__file__).parent.parent / "scripts" / "reconcile_silver_v2.py")
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

SCHEMA = ("mmsi long, t string, latitude double, longitude double, altitude int, is_near_installation boolean, "
          "is_aircraft boolean, inst_id long, inst_name string, inst_kind string, is_onshore boolean, dist_m double, "
          "is_at_installation boolean, is_stationary boolean, speedOverGround double")
NEAR = (True, False, 43765, "OSEBERG A", "FIXED", False, 900.0, False, False, 8.0)


def _silver(spark):
    t = "2026-11-30 10:00:%02d"
    rows = [(257000001, t % 0, 60.0000, 2.8, None) + NEAR, (257000001, t % 10, 60.0003, 2.8, None) + NEAR,
            (257000001, t % 20, 60.0006, 2.8, None) + NEAR,
            (111257514, t % 0, 60.001, 2.801, 500, True, True) + NEAR[2:],          # helicopter, near
            (123456789, t % 0, 60.003, 2.803, None) + NEAR]                         # buoy, near
    return (spark.createDataFrame(rows, SCHEMA).withColumn("event_ts", F.to_timestamp("t")).drop("t")
                 .withColumn("dt", F.to_date("event_ts")).withColumn("hour", F.hour("event_ts")))


def _write(spark, root, drop_clean_row=False):
    silver = _silver(spark)
    silver.write.mode("overwrite").partitionBy("dt", "hour").parquet(str(root / "silver" / "positions"))
    parts = split_positions(silver)
    if drop_clean_row:
        parts["positions"] = parts["positions"].where(F.col("event_ts") != F.to_timestamp(F.lit("2026-11-30 10:00:10")))
    for name in SPLIT_TABLES:
        parts[name].write.mode("overwrite").partitionBy("dt", "hour").parquet(str(root / SPLIT_DIR / name))


def test_split_equal_to_silver_passes(spark, tmp_path):
    _write(spark, tmp_path)
    res = R.reconcile(spark, str(tmp_path))
    d = res["built"][0]
    assert (d["rows_old"], d["rows_new"], d["near_old"], d["near_new"], d["air_old"], d["air_new"]) == (5, 5, 5, 5, 1, 1)
    assert not (res["bad_rows"] or res["bad_near"] or res["bad_proximity"] or res["unbuilt"])


def test_a_missing_row_names_the_day(spark, tmp_path):
    _write(spark, tmp_path, drop_clean_row=True)
    res = R.reconcile(spark, str(tmp_path))
    assert res["bad_rows"] == ["2026-11-30"] and res["bad_near"] == ["2026-11-30"]


def test_day_without_split_rows_is_not_built(spark, tmp_path):
    _write(spark, tmp_path)
    res = R.reconcile(spark, str(tmp_path), to_dt="2026-11-29")       # Silver has nothing that early either
    assert res["built"] == [] and res["unbuilt"] == []
