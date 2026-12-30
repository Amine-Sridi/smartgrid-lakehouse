"""Compare le résultat du job MapReduce (fichiers bruts) au contenu de Bronze : deux moteurs, un même total."""
import sys

from pyspark.sql import functions as F

from common import BRONZE, Step, spark

s = spark("compare-mapreduce")
path = sys.argv[1] if len(sys.argv) > 1 else "hdfs://namenode:8020/control/mapreduce"
with Step("compare_mapreduce") as info:
    mr = s.read.csv(path, sep="\t", schema="month string, building_id string, n long, ok long, kwh double")
    kwh = F.col("consumption_kwh").cast("double")
    br = (s.table(BRONZE).where("source = 'batch'")
          .groupBy(F.when(F.col("event_time").rlike(r"^\d{4}-\d\d-\d\dT"), F.substring("event_time", 1, 7)).otherwise("illisible").alias("month"), "building_id")
          .agg(F.count("*").alias("b_n"), F.sum((kwh >= 0).cast("int")).alias("b_ok"), F.sum(F.when(kwh >= 0, kwh)).alias("b_kwh")))
    j = mr.join(br, ["month", "building_id"], "full").fillna(0)
    r = j.agg(F.count("*").alias("keys"), F.sum("n").alias("mr"), F.sum("b_n").alias("bronze"), F.sum(((F.col("n") != F.col("b_n")) | (F.col("ok") != F.col("b_ok"))).cast("int")).alias("diff"),
              F.max(F.abs(F.col("kwh") - F.col("b_kwh"))).alias("gap")).first()
    info.update(keys=r["keys"], mapreduce_rows=r["mr"], bronze_rows=r["bronze"], groups_different=r["diff"], max_gap_kwh=round(r["gap"], 6))
sys.exit(0 if r["diff"] == 0 and r["gap"] < 0.01 else "Écart entre MapReduce et Bronze")
