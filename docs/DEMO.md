# Démonstration (environ 12 minutes)

**La veille** : exécuter `demo` une fois, pour que les images soient téléchargées, puis `stream-stop`.
**Dix minutes avant** : `up`, puis `stream`. Vérifier que l'heure simulée avance dans le tableau de bord.

| Temps | Montrer | Dire |
|---|---|---|
| 1 min | Schéma d'architecture | La question métier, et pourquoi il faut l'historique et le direct |
| 1 min | HDFS, http://localhost:9870, dossier `/landing` puis `/lakehouse` | 295 Mo de CSV deviennent environ 31 Mo en Bronze |
| 2 min | `sql`, puis les requêtes ci-dessous | Médaillon, rejets motivés, retour dans le temps |
| 3 min | Tableau de bord, onglets Temps réel puis Alertes | Mesure, habitude et prévision sur la même courbe ; une alerte et son effet |
| 1 min | Arrêter puis relancer le streaming : `docker compose --profile stream kill spark-stream`, puis `stream` | Kafka garde les messages, Spark reprend à son point de reprise |
| 2 min | `batch`, puis onglet Historique | L'horizon avance : des barres orange deviennent bleues |
| 1 min | `verify` | Aucun message perdu ni doublé, mêmes énergies dans les deux couches |
| 1 min | Limites | Données simulées, nœud unique, latence de quelques secondes |

Le `batch` dure 7 à 10 minutes : le lancer au début de la présentation et revenir au résultat à la fin.

```sql
SHOW TABLES IN gold;
SELECT reason, count(*) FROM silver.readings_rejected GROUP BY reason;
SELECT committed_at, operation, summary['added-records'] FROM silver.readings.snapshots;
SELECT building_id, kwh, `rank` FROM gold.building_monthly WHERE month = '2026-06' ORDER BY `rank` LIMIT 5;
```

## Questions probables

**Pourquoi Lambda et pas Kappa ?** La référence de consommation demande 28 jours d'historique et se recalcule entièrement si une règle change. Le batch le fait simplement. Kappa imposerait de rejouer tout Kafka, donc de conserver tous les messages.

**Comment garantir l'absence de doublon ?** Trois niveaux : écriture Iceberg validée avec la position Kafka (Bronze), `MERGE` sur (compteur, tranche) dans Silver, clés primaires Cassandra pour les vues.

**Pourquoi un watermark d'une heure ?** Le plus grand retard simulé est de 45 minutes. Plus long, il garderait plus d'état ; plus court, il perdrait des mesures.

**Pourquoi la médiane et la MAD ?** Une seule anomalie passée suffit à gonfler une moyenne et un écart type, pas une médiane.

**Que se passe-t-il si Cassandra tombe ?** Le streaming échoue, Docker le relance, et il reprend au dernier lot validé dès que Cassandra répond.
