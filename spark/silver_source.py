"""
What Gold reads from Silver: the split tables under silver_v2/ (spark/silver_tables.py), never silver/positions.

  ships      silver_v2/positions                                    clean vessel positions
  aircraft   silver_v2/non_vessel_positions, mmsi_class 'aircraft'  rescue helicopters, for helicopter_landings
  not read   other non-vessel stations (aids to navigation, beacons, buoys) and silver_v2/suspect_positions

The live Silver job appends to these tables every 2 minutes and the nightly rebuild corrects the last two days.
Gold calls only the two functions below, so a later change to where or how Silver keeps these tables (Delta Lake,
another layout) is made here and nowhere else in Gold.
"""
from pyspark.sql import functions as F

from spark import gold_plan as plan
from spark.silver_tables import SPLIT_DIR

SHIPS, OTHERS = f"{SPLIT_DIR}/positions", f"{SPLIT_DIR}/non_vessel_positions"


def day_mtimes(P):
    """{day: newest change} over the tables Gold reads, so a day rewritten by the nightly rebuild is recomputed."""
    ships, others = plan.silver_day_mtimes(P(SHIPS)), plan.silver_day_mtimes(P(OTHERS))
    return {d: max(ships.get(d, 0.0), others.get(d, 0.0)) for d in set(ships) | set(others)}


def read_positions(spark, P):
    """Ship and aircraft positions as one DataFrame with Silver's columns, is_aircraft set from the MMSI class.
    Gold's existing filters (NOT is_aircraft for ships, is_aircraft for helicopter landings) work unchanged."""
    read = lambda rel: spark.read.option("mergeSchema", "true").parquet(P(rel))
    ships = read(SHIPS).withColumn("is_aircraft", F.lit(False))
    if not plan.has_data(P(OTHERS)):
        return ships
    aircraft = (read(OTHERS).where(F.col("mmsi_class") == "aircraft").drop("mmsi_class")
                .withColumn("is_aircraft", F.lit(True)))
    return ships.unionByName(aircraft, allowMissingColumns=True)
