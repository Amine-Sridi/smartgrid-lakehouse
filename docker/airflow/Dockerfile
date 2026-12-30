# Airflow installé dans l'image Spark : même Python et mêmes JAR que le cluster,
# donc spark-submit fonctionne en mode client sans incompatibilité de version.
ARG SPARK_VERSION=3.5.8
FROM smartgrid/spark:${SPARK_VERSION}
ARG AIRFLOW_VERSION=2.10.5
RUN PYV=$(python3 -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")') && \
    pip3 install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" psycopg2-binary \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYV}.txt"
ENV AIRFLOW_HOME=/opt/airflow
COPY start-airflow.sh /opt/start-airflow.sh
