"""Silver : typage, contrôle de validité, dédoublonnage, enrichissement.

Traitement incrémental : seuls les instantanés Iceberg ajoutés à Bronze depuis le dernier passage sont lus.
La position est conservée dans une propriété de la table Silver, avec les données qu'elle décrit.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import BRONZE, REJECTED, SILVER, Step, parse_readings, reject_reason, replace_table, spark, table_exists

s = spark("silver-clean")

with Step("silver_reference") as info:
    meters = (s.table("lake.bronze.meters").drop("ingested_at").join(s.table("lake.bronze.buildings").drop("ingested_at"), "building_id"))
    replace_table(meters, "lake.silver.meters")
    replace_table(s.table("lake.bronze.weather").select(F.to_timestamp("hour_start").alias("hour_start"),
                                                         F.col("temperature_c").cast("double").alias("temperature_c")), "lake.silver.weather")

s.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} (
  meter_id STRING, building_id STRING, event_ts TIMESTAMP, kwh DOUBLE, voltage DOUBLE, current DOUBLE, pf DOUBLE,
  usage STRING, building_type STRING, zone STRING, source STRING, ingested_at TIMESTAMP)
  USING iceberg PARTITIONED BY (months(event_ts))
  TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.merge.mode'='merge-on-read')""")
s.sql(f"ALTER TABLE {SILVER} WRITE ORDERED BY meter_id, event_ts")
s.sql(f"""CREATE TABLE IF NOT EXISTS {REJECTED} (
  meter_id STRING, building_id STRING, event_time STRING, consumption_kwh STRING, voltage_v STRING, reason STRING, source STRING,
  source_file STRING, kafka_partition INT, kafka_offset BIGINT, ingested_at TIMESTAMP) USING iceberg PARTITIONED BY (reason)""")

with Step("silver_readings") as info:
    props = {r[0]: r[1] for r in s.sql(f"SHOW TBLPROPERTIES {SILVER}").collect()}
    last, head = props.get("smartgrid.bronze-snapshot"), s.sql(f"SELECT snapshot_id FROM {BRONZE}.refs WHERE name = 'main'").first()[0]
    if last == str(head):
        info["rows_read"] = 0
    else:
        reader = s.read.format("iceberg").option("end-snapshot-id" if last else "snapshot-id", head)
        if last:
            reader = reader.option("start-snapshot-id", last)
        ref = F.broadcast(s.table("lake.silver.meters").select(F.col("meter_id").alias("m_id"), F.col("building_id").alias("m_building"),
                                                                "usage", "building_type", "zone"))
        raw = reader.load(BRONZE)
        typed = (parse_readings(raw).join(ref, F.col("meter_id") == F.col("m_id"), "left")
                 .withColumn("reason", reject_reason(F.col("m_id").isNotNull())).persist())
        info["rows_read"] = typed.count()
        bad = typed.where("reason IS NOT NULL")
        info["rejected"] = {r[0]: r[1] for r in bad.groupBy("reason").count().collect()}
        first = F.row_number().over(Window.partitionBy("meter_id", "event_ts").orderBy("ingested_at", "kafka_offset"))
        good = (typed.where("reason IS NULL").withColumn("rn", first).where("rn = 1")
                .select("meter_id", F.col("m_building").alias("building_id"), "event_ts", "kwh", "voltage", "current", "pf",
                        "usage", "building_type", "zone", "source", "ingested_at"))
        before = s.table(SILVER).count()
        if before == 0:
            good.writeTo(SILVER).append()
        else:  # une mesure déjà connue n'est jamais réinsérée : relancer le job est sans effet
            good.createOrReplaceTempView("incoming")
            lo, hi = good.agg(F.min("event_ts"), F.max("event_ts")).first()
            s.sql(f"""MERGE INTO {SILVER} t USING incoming i
                      ON t.meter_id = i.meter_id AND t.event_ts = i.event_ts AND t.event_ts BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}'
                      WHEN NOT MATCHED THEN INSERT *""")
        bad.select("meter_id", "building_id", "event_time", "consumption_kwh", "voltage_v", "reason", "source", "source_file",
                   "kafka_partition", "kafka_offset", "ingested_at").writeTo(REJECTED).append()
        after = s.table(SILVER).count()
        info["inserted"] = after - before
        info["duplicates"] = info["rows_read"] - sum(info["rejected"].values()) - info["inserted"]
        info["silver_total"] = after
        s.sql(f"ALTER TABLE {SILVER} SET TBLPROPERTIES ('smartgrid.bronze-snapshot'='{head}')")
        typed.unpersist()
