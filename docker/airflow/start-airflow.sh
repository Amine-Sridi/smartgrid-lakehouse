#!/bin/bash
set -e
airflow db migrate
airflow users create --username admin --password admin --firstname Smart --lastname Grid --role Admin --email admin@example.org || true
airflow scheduler &
exec airflow webserver --port 8088
