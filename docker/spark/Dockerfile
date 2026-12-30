# Spark + connecteurs Iceberg, Kafka et PostgreSQL.
# Les JAR sont figés à la construction : aucun téléchargement au lancement des jobs.
ARG SPARK_VERSION=3.5.8
FROM apache/spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu
ARG SPARK_VERSION=3.5.8
ARG ICEBERG_VERSION=1.9.0
ARG MAVEN=https://repo1.maven.org/maven2
USER root
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/
RUN pip3 install --no-cache-dir numpy==1.26.4 cassandra-driver==3.29.2 prometheus-client==0.21.1 pytest==8.3.4
ENV PATH=$PATH:/opt/spark/bin PYSPARK_PYTHON=python3
WORKDIR /opt/spark/work-dir
COPY start-stream.sh /opt/start-stream.sh
