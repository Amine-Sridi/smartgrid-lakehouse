#!/bin/bash
# Démarre le Metastore ou HiveServer2 (argument 1).
set -e
export HIVE_CONF_DIR=/opt/hive/conf
if [ "$1" = "metastore" ]; then
  # -info échoue tant que le schéma n'existe pas : initialisation au premier démarrage seulement
  /opt/hive/bin/schematool -dbType postgres -info || /opt/hive/bin/schematool -dbType postgres -initSchema
fi
exec /opt/hive/bin/hive --service "$1"
