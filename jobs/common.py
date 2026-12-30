"""Fonctions partagées par les jobs batch et par l'application de streaming.

Les règles métier (validité d'une mesure, type de jour, détection d'anomalie) sont définies ici une
seule fois : c'est la réponse au principal défaut de l'architecture Lambda, la double logique.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

LANDING = os.getenv("LANDING", "hdfs://namenode:8020/landing")
CHECKPOINTS = os.getenv("CHECKPOINTS", "hdfs://namenode:8020/checkpoints")
DATA_DIR = os.getenv("DATA_DIR", "/data")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")

BRONZE = "lake.bronze.readings"
SILVER = "lake.silver.readings"
REJECTED = "lake.silver.readings_rejected"

SLOTS_PER_HOUR = 4
KWH_TO_KW = 4.0                 # énergie sur 15 min -> puissance moyenne
VOLTAGE_RANGE = (180.0, 270.0)
MAX_KWH = 500.0
HOLIDAYS = ["01-01", "03-20", "04-09", "05-01", "07-25"]

# Seuils retenus par evaluate_anomalies.py (choisis sur mai 2026, mesurés sur juin 2026)
BASELINE_DAYS = 28
Z_THRESHOLD = float(os.getenv("Z_THRESHOLD", 4.0))
RATIO_THRESHOLD = float(os.getenv("RATIO_THRESHOLD", 1.7))
MIN_PEERS = 10                  # en dessous, la correction de contexte n'est pas fiable

RAW_COLUMNS = ["meter_id", "building_id", "event_time", "consumption_kwh", "voltage_v", "current_a", "power_factor"]


def spark(app: str) -> SparkSession:
    s = SparkSession.builder.appName(app).getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def day_type(ts: Column) -> Column:
    """'ferie' (dimanche ou jour férié), 'samedi' ou 'ouvre'."""
    dow = F.dayofweek(ts)  # 1 = dimanche
    return (F.when((dow == 1) | F.date_format(ts, "MM-dd").isin(HOLIDAYS), "ferie")
             .when(dow == 7, "samedi").otherwise("ouvre"))


def parse_readings(df: DataFrame) -> DataFrame:
    """Type les colonnes brutes ; une valeur illisible devient NULL (jamais une erreur)."""
    return (df.withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ss"))
              .withColumn("kwh", F.col("consumption_kwh").cast("double"))
              .withColumn("voltage", F.col("voltage_v").cast("double"))
              .withColumn("current", F.col("current_a").cast("double"))
              .withColumn("pf", F.col("power_factor").cast("double")))


def reject_reason(known_meter: Column) -> Column:
    """Motif de rejet d'une mesure typée, NULL si elle est valide."""
    return (F.when(F.col("event_ts").isNull(), "horodatage_illisible")
             .when(~known_meter, "compteur_inconnu")
             .when(F.col("kwh").isNull(), "consommation_manquante")
             .when((F.col("kwh") < 0) | (F.col("kwh") > MAX_KWH), "consommation_aberrante")
             .when(F.col("voltage").isNull() | ~F.col("voltage").between(*VOLTAGE_RANGE), "tension_hors_plage"))


def peer_context(df: DataFrame) -> DataFrame:
    """Facteur commun aux compteurs de même usage au même instant : médiane de mesure / référence.

    Une vague de chaleur fait monter toutes les climatisations ensemble : ce facteur l'absorbe, et seul
    un compteur qui s'écarte de ses pairs reste suspect."""
    ratio = F.col("kwh") / F.greatest(F.col("median_kwh"), F.lit(0.002))
    return (df.groupBy("usage", "event_ts").agg(F.percentile_approx(ratio, 0.5, 1000).alias("context"), F.count("*").alias("peers"))
              .where(F.col("peers") >= MIN_PEERS).drop("peers").withColumn("context", F.greatest(F.lit(0.2), F.least(F.lit(5.0), F.col("context")))))


def with_detection(df: DataFrame, z: float = Z_THRESHOLD, ratio: float = RATIO_THRESHOLD) -> DataFrame:
    """Compare chaque mesure à sa valeur attendue (median_kwh x context).

    Score robuste = écart à l'attendu / dispersion (MAD), avec un plancher de 10 % de l'attendu."""
    df = df.withColumn("expected_kwh", F.col("median_kwh") * F.coalesce(F.col("context"), F.lit(1.0)))
    exp, night = F.col("expected_kwh"), (F.hour("event_ts") >= 22) | (F.hour("event_ts") < 5)
    scale = F.greatest(1.4826 * F.col("mad_kwh"), 0.10 * exp, F.lit(0.01))
    df = df.withColumn("score", F.round((F.col("kwh") - exp) / scale, 2))
    high = (F.col("score") >= z) & (F.col("kwh") >= ratio * exp)
    return (df.withColumn("kind", F.when((F.col("kwh") <= 0.05 * exp) & (exp >= 0.02), "coupure")
                                   .when(high & night, "derive_nocturne").when(high, "surconsommation"))
              .withColumn("severity", F.when(F.col("kind") == "coupure", "critique")
                                       .when(F.col("kind").isNotNull() & (F.col("score") >= 2 * z), "critique")
                                       .when(F.col("kind").isNotNull(), "moyenne")))


def compute_baseline(s: SparkSession, start, end) -> DataFrame:
    """Référence par compteur, type de jour et heure : médiane et MAD des mesures de [start, end)."""
    w = (s.table(SILVER).where((F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(end)))
          .select("meter_id", "building_id", day_type(F.col("event_ts")).alias("day_type"), F.hour("event_ts").alias("hour"), "kwh"))
    med = w.groupBy("meter_id", "building_id", "day_type", "hour").agg(
        F.percentile_approx("kwh", 0.5, 1000).alias("median_kwh"), F.count("*").alias("samples"))
    keys = ["meter_id", "day_type", "hour"]
    mad = (w.join(F.broadcast(med.select(*keys, "median_kwh")), keys)
            .groupBy(*keys).agg(F.percentile_approx(F.abs(F.col("kwh") - F.col("median_kwh")), 0.5, 1000).alias("mad_kwh")))
    return med.join(mad, keys)


def table_exists(s: SparkSession, name: str) -> bool:
    return s.catalog.tableExists(name)


def replace_table(df: DataFrame, name: str, partition: Column | None = None) -> None:
    """Remplacement atomique : les lecteurs voient l'ancien instantané jusqu'à la validation."""
    w = df.writeTo(name).using("iceberg").tableProperty("format-version", "2")
    if partition is not None:
        w = w.partitionedBy(partition)
    w.createOrReplace()


# --------------------------------------------------------------------------- Cassandra
_session = None


def cassandra():
    global _session
    if _session is None:
        from cassandra.cluster import Cluster
        _session = Cluster([CASSANDRA_HOST], connect_timeout=20).connect("smartgrid")
    return _session


def write_cassandra(df: DataFrame, table: str) -> int:
    """Upsert idempotent dans Cassandra (les colonnes du DataFrame portent les noms de la table).

    Seuls des agrégats passent par ici (au plus quelques milliers de lignes) : ils transitent par le
    driver, ce qui évite d'ouvrir une connexion par partition et de dépendre d'un connecteur Spark."""
    return write_rows(df.collect(), df.columns, table)


def write_rows(rows: list, cols: list[str], table: str) -> int:
    from cassandra.concurrent import execute_concurrent_with_args
    st = cassandra().prepare(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})")
    for ok, res in execute_concurrent_with_args(cassandra(), st, [tuple(r) for r in rows], concurrency=64, raise_on_first_error=False):
        if not ok:
            raise res
    return len(rows)


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def set_meta(key: str, value: str) -> None:
    cassandra().execute("INSERT INTO batch_meta (key, value, updated_at) VALUES (%s, %s, %s)", (key, value, now()))


class Step:
    """Chronomètre une étape et conserve la mesure dans data/metrics/batch.jsonl."""

    def __init__(self, name: str):
        self.name, self.info = name, {}

    def __enter__(self):
        self.t = time.time()
        return self.info

    def __exit__(self, exc, *_):
        rec = dict(step=self.name, seconds=round(time.time() - self.t, 1), at=now().isoformat(timespec="seconds"), ok=exc is None, **self.info)
        print("[STEP]", json.dumps(rec, default=str), flush=True)
        try:
            os.makedirs(f"{DATA_DIR}/metrics", exist_ok=True)
            with open(f"{DATA_DIR}/metrics/batch.jsonl", "a") as f:
                f.write(json.dumps(rec, default=str) + "\n")
        except OSError as e:
            print("mesure non enregistrée :", e)
