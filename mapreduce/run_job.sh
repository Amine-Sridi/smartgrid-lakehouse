#!/bin/bash
# Contrôle indépendant de l'ingestion : MapReduce (Hadoop Streaming) sur YARN, à lancer depuis le conteneur namenode.
set -e
OUT=/control/mapreduce
hdfs dfs -rm -r -f -skipTrash $OUT
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -D mapreduce.job.name=smartgrid-controle -D mapreduce.job.reduces=2 -D stream.num.map.output.key.fields=2 \
  -files /opt/mapreduce/mapper.awk,/opt/mapreduce/reducer.awk \
  -mapper "awk -f mapper.awk" -reducer "awk -f reducer.awk" \
  -input /landing/readings -output $OUT
hdfs dfs -cat "$OUT/part-*" | sort | head -5
