#!/bin/bash
# Dépose les fichiers bruts dans la zone d'atterrissage HDFS (depuis le conteneur namenode).
set -e
hdfs dfs -mkdir -p /landing/readings /landing/weather
hdfs dfs -put -f /data/landing/readings/*.csv /landing/readings/
hdfs dfs -put -f /data/landing/weather/weather.csv /landing/weather/
hdfs dfs -du -h /landing/readings
