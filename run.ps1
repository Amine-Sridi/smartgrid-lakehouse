# SmartGrid Analytics : point d'entrée unique pour PowerShell. Mêmes commandes que run.sh.
param([Parameter(Position = 0)][string]$Command = "help", [Parameter(ValueFromRemainingArguments = $true)][string[]]$Rest)
Set-Location $PSScriptRoot
if (-not (Test-Path .env)) { Copy-Item .env.example .env }

function DC { & docker compose @args; if ($LASTEXITCODE -ne 0) { throw "docker compose $args a échoué (code $LASTEXITCODE)" } }
function Job([string[]]$a) { Write-Host "--- $($a[0])"; DC exec -T -w /opt/jobs spark-master spark-submit @a }

switch ($Command) {
  "up" {
    New-Item -ItemType Directory -Force data | Out-Null
    DC build spark-master metastore dashboard
    DC up -d --wait namenode datanode postgres metastore spark-master spark-worker kafka cassandra
    DC exec -T cassandra cqlsh -f /conf/schema.cql
    DC up -d dashboard
    Write-Host "Tableau de bord : http://localhost:8501"
  }
  "data" {
    DC run --rm tools python /app/simulator/generate_history.py
    DC exec -T namenode bash /opt/scripts/load_landing.sh
  }
  "batch" { foreach ($j in "bronze_ingest", "silver_clean", "gold_build", "quality_checks", "forecast", "publish_views", "maintenance") { Job @("$j.py") } }
  "job" { Job $Rest }
  "stream" { DC --profile stream up -d --build meters-simulator spark-stream }
  "stream-stop" { DC --profile stream stop meters-simulator spark-stream }
  "evaluate" { Job @("evaluate_anomalies.py") }
  "verify" { Job @("verify_lambda.py") }
  "mapreduce" {
    DC --profile yarn up -d resourcemanager nodemanager
    Start-Sleep 20
    DC exec -T namenode bash /opt/mapreduce/run_job.sh
    Job @("compare_mapreduce.py")
  }
  "sql" {
    DC --profile sql up -d spark-sql
    Write-Host "Démarrage du serveur SQL..."; Start-Sleep 25
    DC exec spark-sql /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n root
  }
  "hive" {
    DC --profile hive up -d hiveserver2
    Write-Host "Démarrage de HiveServer2..."; Start-Sleep 60
    DC exec hiveserver2 /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000 -n root
  }
  "airflow" { DC build spark-master; DC --profile airflow up -d --build airflow; Write-Host "Airflow : http://localhost:8088 (admin / admin)" }
  "monitoring" { DC --profile monitoring up -d; Write-Host "Grafana : http://localhost:3000   Prometheus : http://localhost:9090" }
  "test" { DC exec -T -w /opt -e SPARK_CONF_DIR=/tmp spark-master python3 -m pytest -q -p no:cacheprovider tests }
  "demo" { foreach ($c in "up", "data", "batch", "stream") { & $PSCommandPath $c }; Write-Host "Démonstration prête : http://localhost:8501" }
  "status" { DC --profile "*" ps }
  "logs" { DC --profile "*" logs -f --tail 100 @Rest }
  "down" { DC --profile "*" down }
  "clean" { DC --profile "*" down -v; Remove-Item -ErrorAction SilentlyContinue data/simulator_state.json; Write-Host "Volumes supprimés. Le dossier data/ est conservé." }
  default { Write-Host "Commandes : up data batch stream stream-stop evaluate verify mapreduce sql hive airflow monitoring test demo status logs job down clean" }
}
