#!/bin/bash
# Lance l'application de streaming avec des réglages adaptés à de très petits micro-lots :
#  - fermeture des petits fichiers d'état HDFS : attente initiale ramenée de 400 ms à 20 ms ;
#  - ordonnanceur FAIR : une requête longue ne bloque pas les deux autres ;
#  - AQE désactivé : son coût de replanification dépasse son gain sur quelques milliers de lignes.
exec spark-submit \
  --conf spark.cores.max=2 --conf spark.executor.memory=768m --conf spark.sql.shuffle.partitions=2 \
  --conf spark.scheduler.mode=FAIR --conf spark.sql.adaptive.enabled=false \
  --conf spark.hadoop.dfs.client.block.write.locateFollowingBlock.initial.delay.ms=20 \
  "${JOBS_DIR:-/opt/jobs}/stream_app.py" "$@"
