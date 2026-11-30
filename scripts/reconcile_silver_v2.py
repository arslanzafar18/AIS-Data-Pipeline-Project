"""
Reconciles the split Silver tables (silver_v2/) with silver/positions, day by day. Live Silver writes both on every
2-minute batch and the nightly rebuild rewrites the last two days, so this is the check that they never drift apart:

  rows        silver/positions  ==  positions + non_vessel_positions + suspect_positions
  near        near-installation rows on both sides are equal
  proximity   position_installation  ==  near-installation rows of the clean positions
  aircraft    aircraft rows on both sides (reported only: rows written before Silver kept altitude may differ)

A day with no split rows at all is reported as "not built", not as a failure. Exit code 1 if any built day differs,
so a timer or CI run notices. Reads only the few columns it counts, in local mode with 2 cores, next to the pipeline.

  PYSPARK_SUBMIT_ARGS="--driver-memory 3g pyspark-shell" PYTHONPATH=. python scripts/reconcile_silver_v2.py \\
      --root data/prod [--from-dt YYYY-MM-DD] [--to-dt YYYY-MM-DD]       (default: every day up to yesterday)
"""
import argparse, os, sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from spark.gold_plan import has_data
from spark.silver_tables import SPLIT_DIR


def per_day(df, prefix, aircraft):
    """dt, <prefix>_rows, <prefix>_near, <prefix>_air for one table."""
    near = F.col("is_near_installation") if "is_near_installation" in df.columns else F.lit(False)
    return (df.groupBy(F.col("dt").cast("string").alias("dt"))
              .agg(F.count("*").alias(f"{prefix}_rows"),
                   F.sum(F.coalesce(near, F.lit(False)).cast("int")).alias(f"{prefix}_near"),
                   F.sum(F.coalesce(aircraft, F.lit(False)).cast("int")).alias(f"{prefix}_air")))


def reconcile(spark, root, from_dt=None, to_dt=None):
    """Per-day counts of both sides and the days that differ, as plain Python values."""
    def read(rel):
        path = os.path.join(root, rel)
        if not has_data(path):
            return None
        df = spark.read.option("mergeSchema", "true").parquet(path)
        if from_dt:
            df = df.where(F.col("dt") >= F.to_date(F.lit(from_dt)))
        return df.where(F.col("dt") <= F.to_date(F.lit(to_dt))) if to_dt else df

    col = lambda df, c: F.col(c) if c in df.columns else F.lit(None)
    old = read("silver/positions")
    if old is None:
        raise SystemExit(f"no Silver positions under {root}")
    sides = [per_day(old, "old", col(old, "is_aircraft"))]
    for name, air in (("positions", lambda d: F.lit(False)),
                      ("non_vessel_positions", lambda d: col(d, "mmsi_class") == "aircraft"),
                      ("suspect_positions", lambda d: F.lit(False))):
        df = read(f"{SPLIT_DIR}/{name}")
        if df is not None:
            sides.append(per_day(df, name, air(df)))
    prox = read(f"{SPLIT_DIR}/position_installation")
    if prox is not None:
        sides.append(prox.groupBy(F.col("dt").cast("string").alias("dt")).agg(F.count("*").alias("prox_rows")))

    joined = sides[0]
    for s in sides[1:]:
        joined = joined.join(s, "dt", "left")
    have = set(joined.columns)
    get = lambda r, c: (r[c] or 0) if c in have else 0
    days = []
    for r in joined.orderBy("dt").collect():
        new = sum(get(r, f"{t}_rows") for t in ("positions", "non_vessel_positions", "suspect_positions"))
        new_near = sum(get(r, f"{t}_near") for t in ("positions", "non_vessel_positions", "suspect_positions"))
        days.append({"dt": r["dt"], "rows_old": r["old_rows"], "rows_new": new,
                     "near_old": r["old_near"] or 0, "near_new": new_near,
                     "clean_near": get(r, "positions_near"), "proximity": get(r, "prox_rows"),
                     "air_old": r["old_air"] or 0, "air_new": get(r, "non_vessel_positions_air")})
    built = [d for d in days if d["rows_new"]]
    return {"built": built, "unbuilt": [d["dt"] for d in days if not d["rows_new"]],
            "bad_rows": [d["dt"] for d in built if d["rows_old"] != d["rows_new"]],
            "bad_near": [d["dt"] for d in built if d["near_old"] != d["near_new"]],
            "bad_proximity": [d["dt"] for d in built if d["clean_near"] != d["proximity"]],
            "bad_air": [d["dt"] for d in built if d["air_old"] != d["air_new"]]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="data/prod", help="data root that holds silver/ and silver_v2/")
    ap.add_argument("--from-dt")
    ap.add_argument("--to-dt", default=(datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d"),
                    help="last day to compare (default: yesterday; today is still being written)")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("reconcile_silver_v2").master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    res = reconcile(spark, a.root, a.from_dt, a.to_dt)
    b = res["built"]
    tot = lambda k: sum(d[k] for d in b)
    first, last = (b[0]["dt"], b[-1]["dt"]) if b else ("-", "-")
    print(f"{len(b)} days compared ({first} to {last}); not built yet: {len(res['unbuilt'])} {res['unbuilt'][:3]}")
    print(f"rows:       silver/positions {tot('rows_old'):,}  split {tot('rows_new'):,}  "
          f"days that differ: {len(res['bad_rows'])} {res['bad_rows'][:8]}")
    print(f"near inst:  silver/positions {tot('near_old'):,}  split {tot('near_new'):,}  "
          f"days that differ: {len(res['bad_near'])} {res['bad_near'][:8]}")
    print(f"proximity:  clean near {tot('clean_near'):,}  position_installation {tot('proximity'):,}  "
          f"days that differ: {len(res['bad_proximity'])} {res['bad_proximity'][:8]}")
    print(f"aircraft:   silver/positions {tot('air_old'):,}  split {tot('air_new'):,}  "
          f"days that differ: {len(res['bad_air'])} {res['bad_air'][:8]}  (reported only)")
    failed = res["bad_rows"] or res["bad_near"] or res["bad_proximity"]
    print("RESULT:", "FAIL" if failed else "PASS")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
