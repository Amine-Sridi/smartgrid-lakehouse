"""Publication des vues batch dans Cassandra, puis avancée de l'horizon batch.

L'horizon est écrit en dernier : le tableau de bord ne bascule sur les nouvelles vues que lorsqu'elles sont complètes.
"""
from datetime import timedelta

from pyspark.sql import functions as F

from common import SILVER, Step, set_meta, spark, write_cassandra

LATE_MARGIN = timedelta(hours=1)  # même tolérance au retard que le watermark du streaming
s = spark("publish-views")
with Step("publish_views") as info:
    last = s.table(SILVER).agg(F.max("event_ts")).first()[0] + timedelta(minutes=15)
    # un jour est clos si une heure de données plus récentes est arrivée ; l'historique livré en fichiers est complet par nature
    stream = s.table(SILVER).where("source = 'stream'").limit(1).count() > 0
    closed = (last - LATE_MARGIN if stream else last).replace(hour=0, minute=0) - timedelta(days=1)
    meters = s.table("lake.silver.meters")
    b = meters.groupBy("building_id", "building_name", "building_type", "zone", "surface_m2", "subscribed_kw").agg(F.count("*").cast("int").alias("meters"))
    info["buildings"] = write_cassandra(b, "bv_buildings")
    d = s.table("lake.gold.building_daily").where(F.col("day") <= F.lit(closed.date()))
    info["daily"] = write_cassandra(d.select(F.date_format("day", "yyyy-MM").alias("month"), "day", "building_id", "kwh", "peak_kw", "load_factor", "completeness"), "bv_daily")
    an = s.table("lake.gold.anomalies").groupBy("building_id", F.date_format("event_ts", "yyyy-MM").alias("month")).agg(F.count("*").cast("int").alias("anomalies"))
    m = s.table("lake.gold.building_monthly").join(an, ["building_id", "month"], "left").fillna(0, ["anomalies"])
    info["monthly"] = write_cassandra(m.select("month", "building_id", "rank", "kwh", "kwh_per_m2", "peak_kw", "night_share", "anomalies"), "bv_monthly")
    info["profile"] = write_cassandra(s.table("lake.gold.building_profile").select("day_type", "hour", "building_id", "expected_kw"), "bv_profile")
    info["forecast"] = write_cassandra(s.table("lake.gold.forecast").select(F.to_date("hour_start").alias("day"), "hour_start", "building_id", "forecast_kwh"), "bv_forecast")
    set_meta("batch_horizon", str(closed.date()))
    info["batch_horizon"] = str(closed.date())
