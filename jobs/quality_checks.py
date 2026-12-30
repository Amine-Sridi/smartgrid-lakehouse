"""Contrôles de qualité : chaque passage ajoute une ligne par contrôle dans lake.ops.quality et dans Cassandra.

Un contrôle bloquant en échec fait échouer le job, donc la chaîne Airflow, avant la publication des vues batch.
"""
import sys

from pyspark.sql import functions as F

from common import BRONZE, REJECTED, SILVER, Step, now, spark, write_cassandra

s = spark("quality-checks")
silver, run_at = s.table(SILVER), now()
with Step("quality_checks") as info:
    n_bronze, n_silver, n_rej = s.table(BRONZE).count(), silver.count(), s.table(REJECTED).count()
    keys = silver.select("meter_id", "event_ts").distinct().count()
    orphans = silver.join(s.table("lake.silver.meters").select("meter_id"), "meter_id", "left_anti").count()
    nulls = silver.where("kwh IS NULL OR event_ts IS NULL OR kwh < 0").count()
    comp = s.table("lake.gold.building_hourly").agg(F.sum("readings") / F.sum("expected_readings")).first()[0]
    # réconciliation inter-couches sur les heures complètes, là où aucune estimation n'intervient
    full = s.table("lake.gold.building_hourly").where("readings = expected_readings").select("building_id", "hour_start", "kwh")
    re = (silver.groupBy("building_id", F.date_trunc("hour", "event_ts").alias("hour_start")).agg(F.sum("kwh").alias("s"))
          .join(full, ["building_id", "hour_start"]).agg(F.max(F.abs(F.col("s") - F.col("kwh")))).first()[0])
    checks = [  # nom, valeur, réussite, bloquant
        ("unicite_silver_doublons", n_silver - keys, n_silver == keys, True),
        ("validite_silver_valeurs_invalides", nulls, nulls == 0, True),
        ("integrite_compteurs_orphelins", orphans, orphans == 0, True),
        ("reconciliation_silver_gold_ecart_max_kwh", re, re < 0.001, True),
        ("completude_gold_ratio", comp, comp > 0.98, False),
        ("taux_rejet_bronze", n_rej / n_bronze, n_rej / n_bronze < 0.02, False),
        ("volume_bronze_lignes", n_bronze, n_bronze > 0, True),
    ]
    rows = [("all", run_at, n, float(v), "OK" if ok else ("ECHEC" if block else "ALERTE")) for n, v, ok, block in checks]
    df = s.createDataFrame(rows, "bucket string, run_at timestamp, check_name string, value double, status string")
    if s.catalog.tableExists("lake.ops.quality"):
        df.writeTo("lake.ops.quality").append()
    else:
        df.writeTo("lake.ops.quality").using("iceberg").create()
    write_cassandra(df, "bv_quality")
    for r in rows:
        print(f"[{r[4]}] {r[2]} = {r[3]:.6g}")
        info[r[2]] = r[3]
if any(r[4] == "ECHEC" for r in rows):
    sys.exit("Contrôle bloquant en échec : les vues batch ne sont pas publiées.")
