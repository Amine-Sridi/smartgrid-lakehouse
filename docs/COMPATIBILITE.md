# Versions et vérifications

| Composant | Version livrée | Contrainte |
|---|---|---|
| Spark | 3.5.8, Scala 2.12, Java 17 | Client Hive 2.3.9 et client Hadoop 3.3.4 embarqués |
| Iceberg | 1.9.0 (`iceberg-spark-runtime-3.5_2.12`) | Doit correspondre à Spark 3.5 et Scala 2.12 |
| Hive | 3.1.3 | Dernière version dont l'API Thrift contient `get_table`, appelée par Spark 3.5 et Iceberg ; absent de Hive 4.0.1 |
| Iceberg pour Hive | 1.6.1 (`iceberg-hive-runtime`) | Compatible Java 8, utilisé par l'image Hive |
| Kafka | 3.9.1 | Client 3.4.1 côté Spark, protocole compatible |
| Cassandra | 4.1 | Pilote Python 3.29.2 |
| Hadoop | 3.3.6 | Même branche que le client de Spark |

## Ce qui a été exécuté avant la livraison

Banc d'essai sans conteneurs (2 cœurs, 6 Go), avec les fichiers de configuration et le code de ce dépôt :

- chaîne batch complète sur 295 Mo, deux fois depuis zéro, et passages incrémentaux ;
- streaming pendant 15 jours simulés, avec arrêts brutaux et reprises ;
- chaîne complète lancée par le DAG Airflow (`airflow dags test`) ;
- requêtes HiveQL par Beeline ; métriques collectées par Prometheus ; tableau de bord ; 13 tests automatiques.

Versions identiques à la livraison : Spark, Iceberg, Kafka, Airflow. Versions antérieures : HDFS 2.7.3, Cassandra 4.0-beta4, Metastore 2.3.9.

## Ce qui reste à confirmer au premier lancement

- la construction et le démarrage des images Docker (`docker compose config` est valide, les images et les bibliothèques référencées existent) ;
- le job MapReduce sur YARN (scripts `awk` testés hors cluster) ;
- HiveServer2 (profil `hive`) et l'affichage dans Grafana ;
- `run.ps1`, équivalent de `run.sh`.
