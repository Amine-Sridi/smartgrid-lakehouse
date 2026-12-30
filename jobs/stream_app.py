"""Couche vitesse : une application Spark Structured Streaming, trois requêtes indépendantes sur le même topic.

  bronze     Kafka -> lake.bronze.readings (Iceberg, exactement une fois) : alimente la couche batch
  slots      énergie et puissance par bâtiment et par tranche de 15 min  -> Cassandra rt_slots
  detection  dernier état des compteurs et anomalies face à la référence calculée par le batch -> Cassandra

Chaque requête a son propre point de reprise dans HDFS : après un arrêt, chacune repart de son dernier offset validé.
"""
import argparse
import json
import os
import time
from datetime import timedelta

from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import LongType, StringType, StructField, StructType

from common import (BRONZE, CHECKPOINTS, DATA_DIR, KWH_TO_KW, RAW_COLUMNS, cassandra, day_type, now, parse_readings, peer_context, reject_reason,
                    spark, with_detection, write_cassandra, write_rows)

RECENT = timedelta(hours=4)  # tranches dont le contexte est utile : au-delà, une mesure est trop en retard

p = argparse.ArgumentParser()
p.add_argument("--queries", default="bronze,slots,detection")
p.add_argument("--trigger", default="5 seconds")
p.add_argument("--bronze-trigger", default="30 seconds")
p.add_argument("--max-offsets", default="100000", help="messages maximum par micro-lot, borne la reprise après un arrêt")
p.add_argument("--checkpoints", default=f"{CHECKPOINTS}/stream")
p.add_argument("--baseline-snapshot", help="fige la référence batch : rejoue un flux passé avec ce que l'on savait alors")
p.add_argument("--once", action="store_true", help="traite tout le retard puis s'arrête (tests)")
a = p.parse_args()

G_IN = Gauge("smartgrid_input_rows_per_second", "Débit d'entrée", ["query"])
G_OUT = Gauge("smartgrid_processed_rows_per_second", "Débit de traitement", ["query"])
G_DUR = Gauge("smartgrid_batch_duration_seconds", "Durée du dernier micro-lot", ["query"])
G_LAG = Gauge("smartgrid_kafka_lag_messages", "Messages en attente (partition la plus en retard)", ["query"])
G_STATE = Gauge("smartgrid_state_rows", "Lignes conservées en état", ["query"])
C_ANOM = Counter("smartgrid_anomalies_total", "Anomalies détectées", ["kind"])
C_BAD = Counter("smartgrid_invalid_readings_total", "Mesures écartées du calcul temps réel", ["reason"])
H_LAT = Histogram("smartgrid_end_to_end_latency_seconds", "Délai entre l'émission par le compteur et l'écriture dans Cassandra",
                  buckets=(1, 2, 3, 5, 7.5, 10, 15, 20, 30, 60, 120))

s = spark("smartgrid-stream")
cassandra()  # échoue tout de suite si la base de service est absente


class Metrics(StreamingQueryListener):
    """Publie l'avancement de chaque requête vers Prometheus et vers un journal JSON."""

    def onQueryStarted(self, e): pass
    def onQueryIdle(self, e): pass
    def onQueryTerminated(self, e): print("requête terminée", e.id, e.exception)

    def onQueryProgress(self, e):
        j = json.loads(e.progress.json)
        n = j.get("name") or "?"
        lag = max((float((x.get("metrics") or {}).get("maxOffsetsBehindLatest") or 0) for x in j["sources"]), default=0)
        dur = j["durationMs"].get("triggerExecution", 0) / 1000
        G_IN.labels(n).set(j.get("inputRowsPerSecond") or 0); G_OUT.labels(n).set(j.get("processedRowsPerSecond") or 0)
        G_DUR.labels(n).set(dur); G_LAG.labels(n).set(lag); G_STATE.labels(n).set(sum(o["numRowsTotal"] for o in j["stateOperators"]))
        with open(f"{DATA_DIR}/metrics/stream_progress.jsonl", "a") as f:
            f.write(json.dumps(dict(at=j["timestamp"], query=n, batch=j["batchId"], rows=j["numInputRows"], seconds=dur, lag=lag,
                                    rate=j.get("processedRowsPerSecond"), watermark=j.get("eventTime", {}).get("watermark"))) + "\n")


os.makedirs(f"{DATA_DIR}/metrics", exist_ok=True)
start_http_server(9108)
s.streams.addListener(Metrics())

schema = StructType([StructField(c, StringType()) for c in RAW_COLUMNS] + [StructField("sent_at", LongType())])


def source():
    raw = (s.readStream.format("kafka").option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
           .option("subscribe", os.getenv("TOPIC", "meter-readings")).option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", a.max_offsets).option("failOnDataLoss", "false").load())
    return raw.select(F.col("value").cast("string").alias("payload"), F.from_json(F.col("value").cast("string"), schema).alias("r"),
                      F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset")).select("payload", "r.*", "kafka_partition", "kafka_offset")


meters = F.broadcast(s.table("lake.silver.meters").select(F.col("meter_id").alias("m_id"), F.col("building_id").alias("m_building"), "usage").cache())


def typed():
    return (parse_readings(source()).join(meters, F.col("meter_id") == F.col("m_id"), "left")
            .withColumn("reason", reject_reason(F.col("m_id").isNotNull())))


def start(df, name, trigger, mode="append"):
    w = df.queryName(name).outputMode(mode).option("checkpointLocation", f"{a.checkpoints}/{name}")
    return w.trigger(availableNow=True) if a.once else w.trigger(processingTime=trigger)


queries = []
if "bronze" in a.queries:
    df = source().select(*RAW_COLUMNS, F.when(F.col("meter_id").isNull(), F.col("payload")).alias("corrupt_payload"), F.lit("stream").alias("source"),
                         F.lit(None).cast("string").alias("source_file"), "kafka_partition", "kafka_offset", F.current_timestamp().alias("ingested_at"))
    queries.append(start(df.writeStream.format("iceberg").option("fanout-enabled", "true"), "bronze", a.bronze_trigger).toTable(BRONZE))

if "slots" in a.queries:
    # Le watermark d'une heure accepte les retards et borne l'état ; un doublon dans cette fenêtre est compté une seule fois.
    agg = (typed().where("reason IS NULL").select("meter_id", F.col("m_building").alias("building_id"), "event_ts", "kwh", "voltage")
           .withWatermark("event_ts", "1 hour").dropDuplicatesWithinWatermark(["meter_id", "event_ts"])
           .groupBy(F.window("event_ts", "15 minutes").alias("w"), "building_id")
           .agg(F.sum("kwh").alias("kwh"), F.max("kwh").alias("peak_meter_kwh"), F.avg("voltage").alias("voltage_avg"), F.count("*").cast("int").alias("readings")))

    def write_slots(df, _):
        write_cassandra(df.select(F.to_date("w.start").alias("day"), F.col("w.start").alias("slot_start"), "building_id", F.round("kwh", 4).alias("kwh"),
                                  F.round(F.col("kwh") * KWH_TO_KW, 3).alias("load_kw"), "peak_meter_kwh", F.round("voltage_avg", 1).alias("voltage_avg"),
                                  "readings", F.current_timestamp().alias("updated_at")), "rt_slots")
    queries.append(start(agg.writeStream.foreachBatch(write_slots), "slots", a.trigger, "update").start())

if "detection" in a.queries:
    ref = {"snapshot": None, "df": None, "checked": 0.0, "context": {}}

    def baseline():
        """Référence calculée par le batch ; rechargée dès que la table Gold publie un nouvel instantané."""
        if time.time() - ref["checked"] > 30:
            ref["checked"] = time.time()
            snap = a.baseline_snapshot or s.sql("SELECT snapshot_id FROM lake.gold.meter_baseline.refs WHERE name = 'main'").first()[0]
            if snap != ref["snapshot"]:
                new = s.read.option("snapshot-id", snap).table("lake.gold.meter_baseline").select("meter_id", "day_type", "hour", "median_kwh", "mad_kwh").cache()
                print(f"référence batch chargée : instantané {snap}, {new.count()} lignes", flush=True)
                if ref["df"] is not None:
                    ref["df"].unpersist()
                ref.update(snapshot=snap, df=new)
        return ref["df"]

    def detect(df, _):
        """Quatre petits jobs Spark par micro-lot : contexte des pairs, anomalies, derniers états, statistiques."""
        df = df.withColumn("day_type", day_type(F.col("event_ts"))).withColumn("hour", F.hour("event_ts")).join(
            F.broadcast(baseline()), ["meter_id", "day_type", "hour"], "left").persist()
        try:
            good = df.where("reason IS NULL AND median_kwh IS NOT NULL")
            # Le contexte vient d'abord du micro-lot lui-même : après un arrêt, un lot de rattrapage couvre plusieurs jours.
            # Une mesure en retard arrive, elle, sans ses pairs : le contexte des dernières heures est gardé en mémoire pour elle.
            ctx, here = ref["context"], peer_context(good).persist()
            for r in here.collect():
                ctx[(r.usage, r.event_ts)] = r.context
            for k in sorted(ctx, key=lambda k: k[1])[:-5 * 96]:
                del ctx[k]
            if ctx:
                key = F.concat_ws("|", "usage", F.date_format("event_ts", "yyyy-MM-dd HH:mm"))
                table = F.create_map(*[F.lit(x) for (u, t), c in ctx.items() if t >= max(k[1] for k in ctx) - RECENT for x in (f"{u}|{t:%Y-%m-%d %H:%M}", c)])
                found = with_detection(good.join(F.broadcast(here), ["usage", "event_ts"], "left").withColumn("context", F.coalesce("context", table[key]))).where("kind IS NOT NULL").select(
                    F.to_date("event_ts").alias("day"), F.col("event_ts").alias("event_time"), "meter_id", F.col("m_building").alias("building_id"),
                    "usage", "kind", "severity", "kwh", F.round("expected_kwh", 4).alias("expected_kwh"), "score", F.current_timestamp().alias("detected_at"))
                rows = {(r.meter_id, r.event_time): r for r in found.collect()}  # un doublon ne compte qu'une fois
                write_rows(list(rows.values()), found.columns, "rt_anomalies")
                for r in rows.values():
                    C_ANOM.labels(r.kind).inc()
            here.unpersist()
            last = good.groupBy("m_building", "meter_id", "usage").agg(F.max_by(F.struct("event_ts", "kwh", "voltage"), "event_ts").alias("v"))
            write_cassandra(last.select(F.col("m_building").alias("building_id"), "meter_id", "usage", F.col("v.event_ts").alias("event_time"), "v.kwh", "v.voltage"), "rt_meter_state")
            written, lat = time.time(), []
            for r in df.groupBy("reason", (F.col("sent_at") / 100).cast("long").alias("t")).count().collect():
                if r["reason"]:
                    C_BAD.labels(r["reason"]).inc(r["count"])
                elif r["t"]:
                    lat += [max(0.0, written - r["t"] / 10)] * r["count"]
            for v in lat:
                H_LAT.observe(v)
            if lat:
                lat.sort()
                with open(f"{DATA_DIR}/metrics/latency.jsonl", "a") as f:
                    f.write(json.dumps(dict(at=now().isoformat(), n=len(lat), p50=round(lat[len(lat) // 2], 2), p95=round(lat[int(len(lat) * .95)], 2), max=round(lat[-1], 2))) + "\n")
        finally:
            df.unpersist()
    queries.append(start(typed().writeStream.foreachBatch(detect), "detection", a.trigger).start())

print("requêtes actives :", [q.name for q in queries], flush=True)
if a.once:
    for q in queries:
        q.awaitTermination()
        if q.exception():
            raise q.exception()
else:
    s.streams.awaitAnyTermination()  # l'arrêt d'une requête arrête l'application, que Docker relance sur les points de reprise
