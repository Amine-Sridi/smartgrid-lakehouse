"""Bronze : copie fidèle des sources, sans correction.

- fichiers CSV de télérelève déposés dans HDFS (seuls les nouveaux fichiers sont chargés) ;
- référentiel bâtiments/compteurs lu dans PostgreSQL par JDBC (rôle tenu par Sqoop dans le TP2) ;
- météo horaire.
"""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from common import BRONZE, LANDING, RAW_COLUMNS, Step, replace_table, spark, table_exists

s = spark("bronze-ingest")
for ns in ("bronze", "silver", "gold", "ops"):
    s.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{ns}")

s.sql(f"""CREATE TABLE IF NOT EXISTS {BRONZE} (
  meter_id STRING, building_id STRING, event_time STRING, consumption_kwh STRING, voltage_v STRING, current_a STRING, power_factor STRING,
  corrupt_payload STRING, source STRING, source_file STRING, kafka_partition INT, kafka_offset BIGINT, ingested_at TIMESTAMP)
  USING iceberg PARTITIONED BY (source, days(ingested_at))
  TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')""")

with Step("bronze_reference") as info:
    jdbc = dict(url=os.environ["PG_URL"], user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"], driver="org.postgresql.Driver")
    for t in ("buildings", "meters"):
        df = s.read.format("jdbc").options(**jdbc, dbtable=t).load().withColumn("ingested_at", F.current_timestamp())
        replace_table(df, f"lake.bronze.{t}")
        info[t] = s.table(f"lake.bronze.{t}").count()
    replace_table(s.read.csv(f"{LANDING}/weather", header=True), "lake.bronze.weather")

with Step("bronze_readings") as info:
    schema = StructType([StructField(c, StringType()) for c in RAW_COLUMNS])
    fs_path = s._jvm.org.apache.hadoop.fs.Path(f"{LANDING}/readings")
    fs = fs_path.getFileSystem(s._jsc.hadoopConfiguration())
    files = {f.getPath().getName(): f.getPath().toString() for f in fs.listStatus(fs_path)}
    done = {r[0] for r in s.table(BRONZE).where("source = 'batch'").select("source_file").distinct().collect()}
    todo = [p for n, p in sorted(files.items()) if n not in done]
    info["files"] = len(todo)
    if todo:
        (s.read.csv(todo, header=True, schema=schema)
          .withColumn("source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
          .select(*RAW_COLUMNS, F.lit(None).cast("string").alias("corrupt_payload"), F.lit("batch").alias("source"), "source_file",
                  F.lit(None).cast("int").alias("kafka_partition"), F.lit(None).cast("bigint").alias("kafka_offset"),
                  F.current_timestamp().alias("ingested_at"))
          .writeTo(BRONZE).append())
        info["rows"] = int(s.sql(f"SELECT summary['added-records'] FROM {BRONZE}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0])
    info["bronze_total"] = s.table(BRONZE).count()
