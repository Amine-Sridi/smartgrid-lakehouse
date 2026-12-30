#!/usr/bin/env bash
# SmartGrid Analytics : point d'entrée unique (Linux, macOS, WSL, Git Bash). Sous PowerShell : run.ps1
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] || cp .env.example .env
export MSYS_NO_PATHCONV=1
dc() { docker compose "$@"; }
job() { echo "--- $1"; dc exec -T -w /opt/jobs spark-master spark-submit "$@"; }

case "${1:-help}" in
  up)         # construit les images et démarre le cœur de la plateforme
    mkdir -p data
    dc build spark-master metastore dashboard
    dc up -d --wait namenode datanode postgres metastore spark-master spark-worker kafka cassandra
    dc exec -T cassandra cqlsh -f /conf/schema.cql
    dc up -d dashboard
    echo "Tableau de bord : http://localhost:8501" ;;
  data)       # génère l'historique (environ 295 Mo) et le dépose dans HDFS
    dc run --rm tools python /app/simulator/generate_history.py
    dc exec -T namenode bash /opt/scripts/load_landing.sh ;;
  batch)      # chaîne batch complète
    for j in bronze_ingest silver_clean gold_build quality_checks forecast publish_views maintenance; do job $j.py; done ;;
  job)        shift; job "$@" ;;
  stream)     dc --profile stream up -d --build meters-simulator spark-stream ;;
  stream-stop) dc --profile stream stop meters-simulator spark-stream ;;
  evaluate)   job evaluate_anomalies.py ;;
  verify)     job verify_lambda.py ;;
  mapreduce)  # contrôle indépendant sur YARN
    dc --profile yarn up -d resourcemanager nodemanager; sleep 20
    dc exec -T namenode bash /opt/mapreduce/run_job.sh
    job compare_mapreduce.py ;;
  sql)        # client HiveQL
    dc --profile sql up -d spark-sql; echo "Démarrage du serveur SQL..."; sleep 25
    dc exec spark-sql /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n root ;;
  hive)       # HiveServer2 natif
    dc --profile hive up -d hiveserver2; echo "Démarrage de HiveServer2..."; sleep 60
    dc exec hiveserver2 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000 -n root ;;
  airflow)    dc build spark-master; dc --profile airflow up -d --build airflow; echo "Airflow : http://localhost:8088 (admin / admin)" ;;
  monitoring) dc --profile monitoring up -d; echo "Grafana : http://localhost:3000   Prometheus : http://localhost:9090" ;;
  test)       dc exec -T -w /opt -e SPARK_CONF_DIR=/tmp spark-master python3 -m pytest -q -p no:cacheprovider tests ;;
  demo)       "$0" up; "$0" data; "$0" batch; "$0" stream; echo "Démonstration prête : http://localhost:8501" ;;
  status)     dc --profile '*' ps ;;
  logs)       shift; dc --profile '*' logs -f --tail 100 "$@" ;;
  down)       dc --profile '*' down ;;
  clean)      dc --profile '*' down -v; rm -f data/simulator_state.json || true; echo "Volumes supprimés. Le dossier data/ est conservé." ;;
  *) grep -E '^  [a-z-]+\)' "$0" | sed -E 's/^  ([a-z-]+)\) *(#)? ?(.*)$/  \1/' ; echo "Usage : ./run.sh <commande>" ;;
esac
