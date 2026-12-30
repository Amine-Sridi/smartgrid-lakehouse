"""Gold : indicateurs prêts à l'usage (horaires, journaliers, mensuels), référence de consommation et anomalies historiques."""
from datetime import timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import BASELINE_DAYS, KWH_TO_KW, SILVER, SLOTS_PER_HOUR, Step, compute_baseline, day_type, peer_context, replace_table, spark, table_exists, with_detection

s = spark("gold-build")
silver = s.table(SILVER)
meters = s.table("lake.silver.meters")

with Step("gold_hourly") as info:
    # Les tranches manquantes sont estimées par la moyenne des tranches présentes de la même heure et du même compteur ;
    # la complétude réelle reste publiée à côté de la valeur.
    per_meter = (silver.groupBy("building_id", "meter_id", F.date_trunc("hour", "event_ts").alias("hour_start"))
                 .agg(F.avg("kwh").alias("avg_kwh"), F.count("*").alias("n")))
    slots = (silver.groupBy("building_id", "event_ts").agg(F.sum("kwh").alias("slot_kwh"))
             .groupBy("building_id", F.date_trunc("hour", "event_ts").alias("hour_start")).agg((F.max("slot_kwh") * KWH_TO_KW).alias("peak_kw")))
    n_meters = meters.groupBy("building_id").agg(F.count("*").alias("meters"))
    hourly = (per_meter.groupBy("building_id", "hour_start")
              .agg((F.sum("avg_kwh") * SLOTS_PER_HOUR).alias("kwh"), F.sum("n").alias("readings"))
              .join(slots, ["building_id", "hour_start"]).join(F.broadcast(n_meters), "building_id")
              .join(F.broadcast(s.table("lake.silver.weather")), "hour_start", "left")
              .select("building_id", "hour_start", F.round("kwh", 4).alias("kwh"), F.round("peak_kw", 3).alias("peak_kw"), "readings",
                      (F.col("meters") * SLOTS_PER_HOUR).alias("expected_readings"), "temperature_c", day_type(F.col("hour_start")).alias("day_type")))
    replace_table(hourly, "lake.gold.building_hourly", F.months("hour_start"))
    info["rows"] = s.table("lake.gold.building_hourly").count()

hourly = s.table("lake.gold.building_hourly")
with Step("gold_daily_monthly") as info:
    night = (F.hour("hour_start") >= 22) | (F.hour("hour_start") < 5)
    daily = (hourly.groupBy("building_id", F.to_date("hour_start").alias("day"))
             .agg(F.round(F.sum("kwh"), 3).alias("kwh"), F.round(F.max("peak_kw"), 2).alias("peak_kw"),
                  F.round(F.sum(F.when(night, F.col("kwh")).otherwise(0)), 3).alias("night_kwh"),
                  F.round(F.sum("readings") / F.sum("expected_readings"), 5).alias("completeness"),
                  F.count("*").alias("hours"), F.round(F.avg("temperature_c"), 2).alias("temperature_c"))
             .withColumn("load_factor", F.round(F.col("kwh") / (F.col("peak_kw") * F.col("hours")), 4)))
    replace_table(daily, "lake.gold.building_daily")
    ref = meters.select("building_id", "surface_m2").distinct()
    monthly = (s.table("lake.gold.building_daily").groupBy("building_id", F.date_format("day", "yyyy-MM").alias("month"))
               .agg(F.round(F.sum("kwh"), 2).alias("kwh"), F.max("peak_kw").alias("peak_kw"),
                    F.round(F.sum("night_kwh") / F.sum("kwh"), 4).alias("night_share"), F.count("*").alias("days"))
               .join(F.broadcast(ref), "building_id")
               .withColumn("kwh_per_m2", F.round(F.col("kwh") / F.col("surface_m2"), 3)).drop("surface_m2")
               .withColumn("rank", F.row_number().over(Window.partitionBy("month").orderBy(F.desc("kwh")))))
    replace_table(monthly, "lake.gold.building_monthly")
    info.update(daily=s.table("lake.gold.building_daily").count(), monthly=s.table("lake.gold.building_monthly").count())

first_ts, last_ts = silver.agg(F.min("event_ts"), F.max("event_ts")).first()
with Step("gold_baseline") as info:
    end = last_ts + timedelta(minutes=15)
    replace_table(compute_baseline(s, end - timedelta(days=BASELINE_DAYS), end).withColumn("computed_until", F.lit(end)), "lake.gold.meter_baseline")
    info["rows"] = s.table("lake.gold.meter_baseline").count()
    profile = (s.table("lake.gold.meter_baseline").groupBy("building_id", "day_type", "hour")
               .agg(F.round(F.sum("median_kwh") * KWH_TO_KW, 3).alias("expected_kw")))
    replace_table(profile, "lake.gold.building_profile")

with Step("gold_anomalies") as info:
    # Détection « en marche avant » : chaque mois est jugé avec une référence calculée sur les 28 jours précédents,
    # comme le ferait le temps réel. Les mois déjà analysés et clos ne sont pas recalculés.
    s.sql("""CREATE TABLE IF NOT EXISTS lake.gold.anomalies (meter_id STRING, building_id STRING, usage STRING, event_ts TIMESTAMP, kwh DOUBLE,
             expected_kwh DOUBLE, score DOUBLE, kind STRING, severity STRING) USING iceberg PARTITIONED BY (months(event_ts))""")
    done = {r[0] for r in s.sql("SELECT DISTINCT date_format(event_ts, 'yyyy-MM') FROM lake.gold.anomalies").collect()}
    m = (first_ts + timedelta(days=BASELINE_DAYS + 30)).replace(day=1, hour=0, minute=0)
    while m <= last_ts:
        nxt = (m + timedelta(days=32)).replace(day=1)
        if f"{m:%Y-%m}" not in done or nxt > last_ts:
            base = compute_baseline(s, m - timedelta(days=BASELINE_DAYS), m).drop("building_id", "samples")
            cur = (silver.where((F.col("event_ts") >= F.lit(m)) & (F.col("event_ts") < F.lit(nxt)))
                   .withColumn("day_type", day_type(F.col("event_ts"))).withColumn("hour", F.hour("event_ts"))
                   .join(F.broadcast(base), ["meter_id", "day_type", "hour"]))
            cur = cur.join(F.broadcast(peer_context(cur)), ["usage", "event_ts"], "left")
            found = with_detection(cur).where("kind IS NOT NULL").select("meter_id", "building_id", "usage", "event_ts", "kwh", F.round("expected_kwh", 4).alias("expected_kwh"), "score", "kind", "severity")
            found.writeTo("lake.gold.anomalies").overwrite((F.col("event_ts") >= F.lit(m)) & (F.col("event_ts") < F.lit(nxt)))
        m = nxt
    info["rows"] = s.table("lake.gold.anomalies").count()
