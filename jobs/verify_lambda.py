"""Recette de bout en bout : la couche vitesse et la couche batch racontent-elles la même histoire ?

1. Bronze contient chaque message Kafka une seule fois (couple partition, offset unique et sans trou) ;
2. les énergies calculées en direct (Cassandra) égalent celles recalculées par le batch (Silver) sur les jours clos ;
3. les alertes émises en direct correspondent aux anomalies réellement injectées par le simulateur.
"""
import json
from datetime import date, timedelta

from pyspark.sql import functions as F

from common import BRONZE, DATA_DIR, SILVER, Step, cassandra, spark

s = spark("verify-lambda")
c = cassandra()
with Step("verify_lambda") as info:
    st = s.table(BRONZE).where("source = 'stream'")
    r = st.groupBy("kafka_partition").agg(F.count("*").alias("n"), F.countDistinct("kafka_offset").alias("u"), (F.max("kafka_offset") - F.min("kafka_offset") + 1).alias("span"), F.min("kafka_offset").alias("first"))
    r = r.agg(F.sum("n").alias("n"), F.sum(F.col("n") - F.col("u")).alias("dup"), F.sum(F.col("span") - F.col("u")).alias("holes"), F.max("first").alias("first")).first()
    info["bronze_stream"] = dict(messages=r["n"], doublons=r["dup"], trous=r["holes"], premier_offset=r["first"])

    h = date.fromisoformat(c.execute("SELECT value FROM batch_meta WHERE key = 'batch_horizon'").one().value)
    first = s.table(SILVER).where("source = 'stream'").agg(F.to_date(F.min("event_ts"))).first()[0]
    days = [first + timedelta(days=i) for i in range((h - first).days + 1)]
    rt = [(d, x.slot_start, x.building_id, x.kwh, x.readings) for d in days for x in c.execute("SELECT slot_start, building_id, kwh, readings FROM rt_slots WHERE day = %s", (d,))]
    rt = s.createDataFrame(rt, "day date, slot_start timestamp, building_id string, rt_kwh double, rt_n int")
    ba = (s.table(SILVER).where((F.col("event_ts") >= F.lit(first)) & (F.col("event_ts") < F.lit(h + timedelta(days=1))))
          .groupBy(F.to_date("event_ts").alias("day"), F.col("event_ts").alias("slot_start"), "building_id").agg(F.sum("kwh").alias("b_kwh"), F.count("*").alias("b_n")))
    j = rt.join(ba, ["day", "slot_start", "building_id"], "full").fillna(0)
    t = j.agg(F.count("*").alias("k"), F.sum("rt_kwh").alias("rt"), F.sum("b_kwh").alias("b"), F.sum("rt_n").alias("rtn"), F.sum("b_n").alias("bn"),
              F.sum((F.abs(F.col("rt_kwh") - F.col("b_kwh")) > 0.001).cast("int")).alias("diff")).first()
    info["vitesse_vs_batch"] = dict(jours=len(days), jusqu_au=str(h), couples_tranche_batiment=t["k"], differents=t["diff"], kwh_vitesse=round(t["rt"], 2), kwh_batch=round(t["b"], 2),
                                    ecart_pct=round(abs(t["rt"] - t["b"]) / t["b"] * 100, 5), mesures_vitesse=t["rtn"], mesures_batch=t["bn"])

    truth = (s.read.csv(f"file://{DATA_DIR}/truth/anomalies_stream.csv", header=True)
             .select("meter_id", F.concat_ws("|", "meter_id", "start_time").alias("episode"),
                     F.explode(F.expr("sequence(to_timestamp(start_time), to_timestamp(end_time) - interval 15 minutes, interval 15 minutes)")).alias("event_ts")).dropDuplicates(["meter_id", "event_ts"]))
    al = [(x.meter_id, x.event_time) for d in days for x in c.execute("SELECT meter_id, event_time FROM rt_anomalies WHERE day = %s", (d,))]
    al = s.createDataFrame(al, "meter_id string, event_ts timestamp").withColumn("hit", F.lit(1))
    seen = s.table(SILVER).where((F.col("event_ts") >= F.lit(first)) & (F.col("event_ts") < F.lit(h + timedelta(days=1)))).select("meter_id", "event_ts")
    x = (seen.join(truth, ["meter_id", "event_ts"], "left").join(al, ["meter_id", "event_ts"], "left")
         .agg(F.sum((F.col("episode").isNotNull() & F.col("hit").isNotNull()).cast("int")).alias("tp"), F.sum((F.col("episode").isNull() & F.col("hit").isNotNull()).cast("int")).alias("fp"),
              F.sum((F.col("episode").isNotNull() & F.col("hit").isNull()).cast("int")).alias("fn"), F.countDistinct("episode").alias("ep"),
              F.countDistinct(F.when(F.col("hit").isNotNull(), F.col("episode"))).alias("epf")).first())
    info["alertes_en_direct"] = dict(precision=round(x["tp"] / (x["tp"] + x["fp"]), 4), rappel=round(x["tp"] / (x["tp"] + x["fn"]), 4), episodes=x["ep"], episodes_detectes=x["epf"])
with open(f"{DATA_DIR}/metrics/verify_lambda.json", "w") as f:
    json.dump(info, f, indent=2, default=str)
print(json.dumps(info, indent=2, default=str))
