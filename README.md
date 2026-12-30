# SmartGrid Analytics

**Plateforme Big Data qui suit la consommation électrique de 40 bâtiments (300 compteurs) et repère en quelques secondes ceux qui consomment anormalement.**

![Spark](https://img.shields.io/badge/Spark-3.5.8-E25A1C?logo=apachespark&logoColor=white)
![Iceberg](https://img.shields.io/badge/Iceberg-1.9.0-1F6FEB)
![Kafka](https://img.shields.io/badge/Kafka-3.9.1-231F20?logo=apachekafka&logoColor=white)
![Cassandra](https://img.shields.io/badge/Cassandra-4.1-1287B1?logo=apachecassandra&logoColor=white)
![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-B8960C?logo=apachehadoop&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Un Lakehouse Iceberg conserve l'historique, Kafka et Spark Structured Streaming traitent le direct, et une architecture Lambda réunit les deux. L'historique définit ce qui est normal pour chaque compteur ; le flux dit ce qui se passe maintenant.

![Tableau de bord, onglet Temps réel](docs/images/dashboard-temps-reel.png)
*Onglet Temps réel : puissance mesurée, puissance habituelle et prévision calculée la veille.*

## Sommaire

- [Résultats](#résultats)
- [Architecture](#architecture)
- [Fonctionnement](#fonctionnement)
- [Tableau de bord](#tableau-de-bord)
- [Démarrage](#démarrage)
- [Commandes et interfaces](#commandes-et-interfaces)
- [Organisation du dépôt](#organisation-du-dépôt)
- [Limites](#limites)
- [En cas de problème](#en-cas-de-problème)
- [Documentation](#documentation)

## Résultats

| Mesure | Résultat |
|---|---|
| Historique chargé | 5,2 millions de lignes, 295 Mo de CSV, 6 mois |
| Chaîne batch complète | 6,7 minutes sur 2 cœurs, hors démarrage des applications Spark |
| Latence du flux, de l'émission à Cassandra | 7,0 s (médiane), 8,3 s (95ᵉ centile) |
| Détection d'anomalies, juin 2026 | précision 99,4 %, rappel 98,6 % |
| Prévision du lendemain, erreur relative (WAPE) | 7,7 %, contre 10,9 % en reprenant la semaine précédente |
| Direct comparé au batch, 14 jours simulés | 0 écart sur 53 760 couples (tranche, bâtiment) |
| Messages Kafka retrouvés dans Bronze | 429 665, sans doublon ni manquant, malgré des arrêts brutaux |

Les données sont **simulées**, et ces mesures viennent d'un banc d'essai sans conteneurs (2 cœurs, 6 Go) : voir [Limites](#limites). Les fichiers bruts sont dans [docs/resultats](docs/resultats).

## Architecture

![Architecture Lambda](docs/architecture.png)

Les deux couches s'alimentent l'une l'autre : le streaming écrit chaque message brut dans Bronze, donc le batch peut tout recalculer ; le batch produit la référence sur 28 jours que le streaming utilise pour juger les mesures en direct.

| Rôle | Composant | Raison du choix |
|---|---|---|
| Stockage | HDFS | Porte les fichiers bruts, les tables et les points de reprise |
| Format de table | Iceberg | Transactions ACID, lecture incrémentale, retour dans le temps |
| Catalogue | Hive Metastore | Une seule définition des tables pour Spark et Hive |
| Traitement | Spark | Un seul moteur pour le batch, le streaming et l'apprentissage |
| Messagerie | Kafka (KRaft) | Garde les messages pendant un arrêt de Spark |
| Service | Cassandra | Lectures rapides par clé, écritures idempotentes |
| Référentiel | PostgreSQL | Bâtiments et compteurs, lus par JDBC |
| Tableau de bord | Streamlit | Écrit en Python, rafraîchi automatiquement |
| Exploitation | Airflow, Prometheus, Grafana | Orchestration du batch, supervision |

## Fonctionnement

### Chaîne batch

```mermaid
flowchart LR
    A[bronze_ingest<br/>copie fidèle] --> B[silver_clean<br/>typage, rejets, dédoublonnage]
    B --> C[gold_build<br/>indicateurs, référence]
    C --> D{quality_checks<br/>7 contrôles}
    D -- réussite --> E[forecast<br/>arbres boostés]
    E --> F[publish_views<br/>Cassandra]
    F --> G[maintenance<br/>compactage]
    D -- échec bloquant --> X[Vues non publiées,<br/>dernières valeurs conservées]
```

Aucune ligne ne disparaît sans trace : 5 233 724 lues = 5 195 397 insérées + 17 467 rejetées avec leur motif + 20 860 doublons.

![Durée des étapes du batch](docs/images/duree-batch.png)
*Durée de chaque étape sur les 295 Mo d'historique, 2 cœurs.*

### Couche temps réel

| Requête | Déclenchement | Rôle |
|---|---|---|
| `bronze` | 30 s | Écrit chaque message dans Iceberg, exactement une fois |
| `slots` | 5 s | Agrège l'énergie par bâtiment et par tranche de 15 minutes, avec un watermark d'une heure |
| `detection` | 5 s | Compare chaque mesure à la référence du batch et émet les alertes |

### Fusion Lambda

L'**horizon batch** est le dernier jour complet publié par le batch. Le tableau de bord lit les vues batch jusqu'à cet horizon et les vues temps réel ensuite : aucun jour n'est compté deux fois. Les règles métier sont écrites une seule fois, dans [jobs/common.py](jobs/common.py), et servent aux deux couches.

### Détection d'anomalies

Une vague de chaleur fait monter toutes les climatisations ensemble : un seuil propre à chaque compteur les signale toutes à tort. Chaque mesure est donc aussi comparée aux compteurs de même usage, au même instant :

```text
attendu = médiane du compteur (28 jours, même type de jour, même heure) × facteur commun aux pairs
score   = (mesure − attendu) / max(1,4826 × MAD ; 10 % de l'attendu)
```

Trois types d'alerte : surconsommation, dérive nocturne et coupure. Les seuils ont été choisis sur mai 2026, puis évalués une seule fois sur juin 2026.

![Précision et rappel, avec et sans correction par les pairs](docs/images/detection-precision-rappel.png)
*Sans la correction par les pairs, près de trois alertes sur quatre sont fausses.*

### Prévision

Un `GBTRegressor` (Spark MLlib) prévoit la consommation horaire de chaque bâtiment pour le lendemain. Erreurs sur les 14 derniers jours de juin, absents de l'entraînement :

| Méthode | MAE (kWh) | RMSE (kWh) | WAPE |
|---|---:|---:|---:|
| Même heure, la veille | 9,58 | 22,44 | 14,0 % |
| Même heure, la semaine précédente | 7,40 | 15,98 | 10,9 % |
| **Arbres boostés** | **5,25** | **11,76** | **7,7 %** |

## Tableau de bord

| Historique | Alertes |
|---|---|
| ![Onglet Historique](docs/images/dashboard-historique.png) | ![Onglet Alertes](docs/images/dashboard-alertes.png) |
| Les jours clos viennent du batch (bleu), les suivants du flux (orange). | Mesures anormales par heure et par type. |

![Une coupure sur la courbe d'un bâtiment](docs/images/dashboard-coupure.png)
*Une coupure de compteur vue sur la courbe d'un établissement d'enseignement.*

## Démarrage

### Prérequis

- Docker Desktop (ou Docker Engine) avec Compose 2.20 ou plus récent
- 10 Go de mémoire pour Docker, 25 Go de disque
- Processeur x86-64 (les images Hadoop et Hive 3 n'existent pas pour ARM)

<details>
<summary>Windows : donner 10 Go à Docker</summary>

Docker Desktop utilise par défaut la moitié de la mémoire du PC. Sur une machine de 16 Go, créez `C:\Users\<vous>\.wslconfig`, puis lancez `wsl --shutdown` :

```ini
[wsl2]
memory=10GB
```

</details>

### Lancer la démonstration

```bash
git clone https://github.com/Amine-Sridi/smartgrid-lakehouse.git
cd smartgrid-lakehouse
./run.sh demo
```

Sous PowerShell, remplacez la dernière ligne par `powershell -ExecutionPolicy Bypass -File .\run.ps1 demo`.

Le premier lancement télécharge plusieurs Go d'images. Ensuite, ouvrez http://localhost:8501.

`demo` enchaîne quatre commandes, que l'on peut aussi lancer une par une :

1. `up` construit les images et démarre le cœur de la plateforme
2. `data` génère 295 Mo de relevés et les dépose dans HDFS
3. `batch` exécute la chaîne batch
4. `stream` démarre les compteurs simulés et le streaming

La taille du parc, la période, la graine aléatoire et la vitesse du flux se règlent dans `.env`, créé au premier lancement à partir de [.env.example](.env.example).

## Commandes et interfaces

| Commande | Effet |
|---|---|
| `verify` | Compare la couche vitesse à la couche batch (après `stream`, puis un second `batch`) |
| `evaluate` | Mesure la précision et le rappel de la détection |
| `mapreduce` | Contrôle croisé de l'ingestion par MapReduce sur YARN |
| `sql` / `hive` | Client HiveQL : serveur Thrift de Spark / HiveServer2 |
| `airflow` | Orchestration du batch |
| `monitoring` | Prometheus et Grafana |
| `test` | 13 tests automatiques (après `up`) |
| `stream-stop` | Met le flux en pause ; il reprendra où il s'est arrêté |
| `status`, `logs <service>`, `down` | État, journaux, arrêt |
| `clean` | Arrêt et **suppression des volumes** (HDFS, Kafka, Cassandra, PostgreSQL) |

| Service | Adresse |
|---|---|
| Tableau de bord | http://localhost:8501 |
| HDFS | http://localhost:9870 |
| Spark (cluster / application de streaming) | http://localhost:8080 / http://localhost:4040 |
| YARN | http://localhost:8089 |
| Airflow (admin / admin) | http://localhost:8088 |
| Grafana / Prometheus | http://localhost:3000 / http://localhost:9090 |

Les identifiants fournis sont des valeurs de démonstration : n'exposez pas ces ports hors de votre machine.

## Organisation du dépôt

```text
simulator/    modèle de consommation, générateur d'historique, compteurs temps réel
jobs/         jobs Spark ; common.py contient les règles partagées par le batch et le streaming
mapreduce/    contrôle croisé Hadoop Streaming
dashboard/    tableau de bord Streamlit
airflow/      DAG de la chaîne batch
conf/         configuration de chaque service, schéma Cassandra
docker/       images
scripts/      dépôt des fichiers bruts dans HDFS
tests/        tests automatiques
docs/         figures, démonstration, compatibilité, résultats mesurés
report/       rapport (PDF et Word)
data/         créé à l'exécution : fichiers bruts, vérité terrain, mesures
```

## Limites

- **Données simulées.** Le simulateur applique la même température à tous les compteurs, ce qui favorise la comparaison entre pairs. Sur un parc réel, la précision serait plus basse.
- **Nœud unique.** HDFS, Kafka et Cassandra ont un facteur de réplication de 1. Les reprises testées concernent les processus, pas la perte d'un disque.
- **Images Docker à confirmer.** Le banc d'essai exécutait le code sans conteneurs. La construction des images, MapReduce sur YARN, HiveServer2, l'affichage Grafana et `run.ps1` restent à valider : voir [docs/COMPATIBILITE.md](docs/COMPATIBILITE.md).

## En cas de problème

- **Un service s'arrête sans message** : mémoire insuffisante. Donnez 10 Go à Docker, ou lancez `stream-stop` avant `batch`.
- **`spark-stream` redémarre en boucle** : exécutez `batch` au moins une fois, car le streaming utilise le référentiel et la référence qu'il produit.
- **Repartir de zéro** : `clean`, puis `demo`.

## Documentation

- [Rapport complet (PDF)](report/Rapport_SmartGrid_Analytics.pdf)
- [Déroulé de la démonstration et questions probables](docs/DEMO.md)
- [Versions et vérifications](docs/COMPATIBILITE.md)

## Auteur

**Amine Sridi**, projet Big Data 2026-2027. [GitHub](https://github.com/Amine-Sridi)
