# Hive 3.1.3 : dernière version dont l'API Thrift expose encore get_table(),
# appelée par le client Hive 2.3.9 embarqué dans Spark 3.5 et par Iceberg.
ARG HIVE_VERSION=3.1.3
FROM apache/hive:${HIVE_VERSION}
ARG MAVEN=https://repo1.maven.org/maven2
USER root
ADD --chmod=644 ${MAVEN}/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-hive-runtime/1.6.1/iceberg-hive-runtime-1.6.1.jar /opt/hive/lib/
COPY start-hive.sh /opt/start-hive.sh
