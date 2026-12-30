"""Mesure la détection d'anomalies face à la vérité terrain du simulateur (aucun pipeline ne lit ce fichier).

Les seuils sont choisis sur mai 2026 puis mesurés une seule fois sur juin 2026. La même grille est évaluée
sans correction de contexte, pour montrer ce que cette correction apporte.
"""
import json
from datetime import datetime, timedelta

from pyspark.sql import functions as F

from common import BASELINE_DAYS, DATA_DIR, SILVER, Step, compute_baseline, day_type, peer_context, spark, with_detection

s = spark("evaluate-anomalies")
truth = (s.read.csv(f"file://{DATA_DIR}/truth/anomalies_history.csv", header=True)
         .select("meter_id", F.explode(F.expr("sequence(to_timestamp(start_time), to_timestamp(end_time) - interval 15 minutes, interval 15 minutes)")).alias("event_ts"),
                 F.concat("meter_id", F.lit("|"), "start_time").alias("episode"), F.col("kind").alias("true_kind"))
         .dropDuplicates(["meter_id", "event_ts"]).persist())


def month_frame(m: datetime):
    nxt = (m + timedelta(days=32)).replace(day=1)
    base = compute_baseline(s, m - timedelta(days=BASELINE_DAYS), m).drop("building_id", "samples")
    cur = (s.table(SILVER).where((F.col("event_ts") >= F.lit(m)) & (F.col("event_ts") < F.lit(nxt)))
           .withColumn("day_type", day_type(F.col("event_ts"))).withColumn("hour", F.hour("event_ts")).join(F.broadcast(base), ["meter_id", "day_type", "hour"]))
    return (cur.join(F.broadcast(peer_context(cur)), ["usage", "event_ts"], "left").join(F.broadcast(truth), ["meter_id", "event_ts"], "left")
            .select("meter_id", "event_ts", "kwh", "median_kwh", "mad_kwh", "context", "episode", "true_kind").persist())


def measure(df, z, r):
    d = with_detection(df, z, r)
    hit, real = F.col("kind").isNotNull(), F.col("episode").isNotNull()
    x = d.agg(F.sum((hit & real).cast("int")).alias("tp"), F.sum((hit & ~real).cast("int")).alias("fp"), F.sum((~hit & real).cast("int")).alias("fn"),
              F.countDistinct(F.when(real, F.col("episode"))).alias("episodes"), F.countDistinct(F.when(hit & real, F.col("episode"))).alias("episodes_found")).first()
    p, q = x.tp / max(1, x.tp + x.fp), x.tp / max(1, x.tp + x.fn)
    return dict(z=z, ratio=r, precision=round(p, 4), recall=round(q, 4), f1=round(2 * p * q / max(1e-9, p + q), 4), tp=x.tp, fp=x.fp, fn=x.fn, episodes=x.episodes, episodes_found=x.episodes_found)


with Step("evaluate_anomalies") as info:
    grid = [(z, r) for z in (3.0, 4.0, 5.0, 6.0) for r in (1.5, 1.7, 2.0)]
    val, test = month_frame(datetime(2026, 5, 1)), month_frame(datetime(2026, 6, 1))
    out = {}
    for name, f in (("avec_contexte", lambda d: d), ("sans_contexte", lambda d: d.withColumn("context", F.lit(1.0)))):
        v = [measure(f(val), z, r) for z, r in grid]
        best = max(v, key=lambda m: m["f1"])
        out[name] = dict(validation_mai=v, choisi=best, test_juin=measure(f(test), best["z"], best["ratio"]))
        info[name] = {k: out[name]["test_juin"][k] for k in ("z", "ratio", "precision", "recall", "f1", "episodes", "episodes_found")}
    d = with_detection(test, out["avec_contexte"]["choisi"]["z"], out["avec_contexte"]["choisi"]["ratio"])
    out["rappel_par_type"] = {r[0]: round(r[1], 4) for r in d.where("true_kind IS NOT NULL").groupBy("true_kind").agg(F.avg(F.col("kind").isNotNull().cast("int"))).collect()}
with open(f"{DATA_DIR}/metrics/anomalies.json", "w") as fh:
    json.dump(out, fh, indent=2)
