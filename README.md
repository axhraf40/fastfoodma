# FastFood.ma : pipeline temps réel avec Spark, Kafka et MinIO

![Spark](https://img.shields.io/badge/Spark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.8.0-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2.1-00ADD4)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

FastFood.ma est une plateforme fictive de livraison de repas à Casablanca, Rabat, Marrakech et Tanger. Ce projet suit ses commandes presque en direct : Kafka reçoit les événements, Spark les nettoie et calcule les indicateurs, MinIO les garde en trois couches (Bronze, Silver, Gold). Un graphe relie ensuite clients, commandes, restaurants et livreurs pour repérer les profils atypiques.

Projet du module Écosystème Big Data 2, EMSI, 5e année, 2026-2027. Les données sont simulées.

![Interface web, vue d'ensemble](docs/screenshots/01_interface_vue_ensemble.png)

## Sommaire

- [Essayer en une minute](#essayer-en-une-minute)
- [Architecture](#architecture)
- [Les six parties](#les-six-parties)
- [Interface web](#interface-web)
- [Captures de la pile Spark](#captures-de-la-pile-spark)
- [Résultats](#résultats)
- [Lancer la pile complète](#lancer-la-pile-complète)
- [Structure du dépôt](#structure-du-dépôt)
- [Sécurité](#sécurité)
- [Problèmes rencontrés](#problèmes-rencontrés)
- [Limites connues](#limites-connues)
- [Documents](#documents)

## Essayer en une minute

L'interface web fonctionne avec Python seul, sans Docker ni bibliothèque à installer :

```bash
git clone https://github.com/axhraf40/fastfoodma.git
cd fastfoodma
python interface/app.py
```

Elle s'ouvre sur http://localhost:8600. Au premier lancement, elle génère l'historique de 50 000 événements.

## Architecture

![Architecture](docs/screenshots/10_architecture.png)

Chaque commande passe par plusieurs états. Chaque changement d'état devient un message JSON dans Kafka, avec `order_id` comme clé :

![Cycle d'une commande](docs/screenshots/11_cycle_commande.png)

Le générateur imite les défauts d'un vrai flux : environ 5 % d'événements en retard (jusqu'à 15 minutes) et environ 2 % de doublons.

| Couche | Contenu | Format |
|---|---|---|
| **Bronze** | événements bruts, gardés tels quels | JSON |
| **Silver** | données nettoyées, sans doublons, avec la catégorie du restaurant | Parquet |
| **Gold** | indicateurs par ville et par fenêtre de 10 minutes | Delta Lake |

## Les six parties

| Partie | Ce qu'elle fait | Code |
|---|---|---|
| 1. Cluster | vérifie le Spark Master, les deux Workers et le bucket `lake` | [`part1_cluster.py`](src/part1_cluster.py) |
| 2. RDD | chiffre d'affaires et panier moyen par ville, lineage, shuffle | [`part2_rdd.py`](src/part2_rdd.py) |
| 3. Spark SQL | jointure, plans de Catalyst, UDF contre expression native | [`part3_sql.py`](src/part3_sql.py), [`part3_bench.py`](src/part3_bench.py) |
| 4. Streaming | lecture de Kafka, modes de sortie, watermark de 10 minutes | [`part4_streaming.py`](src/part4_streaming.py) |
| 5. Pipeline fiable | dédoublonnage, trois types de fenêtres, reprise après un arrêt | [`part5_pipeline.py`](src/part5_pipeline.py), [`part5_verify.py`](src/part5_verify.py) |
| 6. Graphe | degrés et motifs (GraphFrames), PageRank et composantes (GraphX) | [`part6_graphframes.py`](src/part6_graphframes.py), [`GraphXAnalysis.scala`](graphx/GraphXAnalysis.scala) |

[`docs/PROJET_EXPLIQUE.md`](docs/PROJET_EXPLIQUE.md) explique tout le projet avec des mots simples.

## Interface web

| | |
|---|---|
| ![Temps réel](docs/screenshots/02_interface_temps_reel.png) **Temps réel :** fenêtres de 10 minutes, doublons retirés et retards ignorés | ![Fiabilité](docs/screenshots/03_interface_fiabilite.png) **Fiabilité :** retard Kafka avant et après la reprise, table Gold |
| ![Graphe](docs/screenshots/04_interface_graphe.png) **Graphe :** classements, avec les profils atypiques en rouge | |

| Écran | D'où viennent les données |
|---|---|
| Vue d'ensemble | historique recalculé en Python, avec les règles de la Partie 2 |
| Temps réel | simulation en mémoire avec le générateur du projet, sans Kafka ni Spark |
| Fiabilité, Graphe | résultats Spark enregistrés dans `outputs/` |
| Services | test des ports de la pile Docker |

## Captures de la pile Spark

| | |
|---|---|
| ![Spark Master](docs/screenshots/20_spark_master.png) **Spark Master :** deux Workers actifs, quatre cœurs | ![Requêtes de streaming](docs/screenshots/24_requetes_streaming.png) **Streaming :** cinq requêtes actives en Partie 4 |
| ![Stages](docs/screenshots/22_spark_stages.png) **Stages :** le shuffle coupe les calculs RDD en deux étapes | ![MinIO](docs/screenshots/21_minio_bucket.png) **MinIO :** le bucket `lake` |

<details>
<summary>Plan de la jointure choisi par Catalyst (BroadcastHashJoin)</summary>

![BroadcastHashJoin](docs/screenshots/23_plan_broadcast_join.png)

</details>

## Résultats

Tous ces chiffres viennent des exécutions enregistrées dans [`outputs/`](outputs).

**Chiffre d'affaires de l'historique** (50 000 événements, 15 584 livraisons, doublons compris) :

| Ville | Chiffre d'affaires (MAD) | Livraisons | Panier moyen (MAD) |
|---|---:|---:|---:|
| Casablanca | 936 862 | 6 340 | 147,77 |
| Rabat | 523 687 | 3 525 | 148,56 |
| Marrakech | 440 643 | 2 982 | 147,77 |
| Tanger | 399 419 | 2 737 | 145,93 |

**Reprise après un arrêt** (Partie 5) :

| Moment | Messages en attente dans Kafka |
|---|---:|
| Juste après l'arrêt | 39 419 |
| Pendant l'arrêt | 42 286 |
| Après la reprise | **0** |

La couche Silver compte alors 89 179 lignes et **aucun doublon**.

**Performances** (médiane de cinq exécutions, sur un PC partagé avec d'autres conteneurs, donc des ordres de grandeur) :

| Calcul | Temps |
|---|---:|
| CA par ville : RDD / DataFrame / SQL | 2,34 s / 1,14 s / 0,66 s |
| 400 000 lignes : UDF Python / `when().otherwise()` | 1,51 s / 0,40 s |

**Graphe** : 71 047 sommets et 148 747 arêtes. GraphFrames et GraphX trouvent les mêmes degrés sur les 18 529 sommets de Rabat. Le livreur L-MAR-03 ressort avec 2 584 commandes, contre 413 en moyenne pour les autres livreurs de Marrakech. Le générateur a placé cette anomalie exprès : une valeur élevée signale un cas à vérifier, pas une fraude.

![Commandes par livreur et par ville](docs/screenshots/30_livreurs_par_ville.png)

<details>
<summary>Extrait du graphe autour du livreur L-MAR-03</summary>

![Motif autour de L-MAR-03](docs/screenshots/31_motif_livreur.png)

</details>

## Lancer la pile complète

Il faut Docker Desktop, environ 5 Go de mémoire libre et PowerShell.

**1. Créer le fichier `.env`**, puis y choisir les identifiants de MinIO :

```powershell
copy .env.example .env
```

**2. Démarrer les services.** Le premier lancement construit l'image Spark :

```powershell
docker compose up -d --build
docker compose ps -a
```

`kafka-init` et `minio-init` doivent finir en `Exited (0)` : ils créent le topic `orders` et le bucket `lake`.

**3. Générer les données et les copier dans le lac :**

```powershell
docker exec jupyter python3 producer/producer.py --mode restaurants
docker exec jupyter python3 producer/producer.py --mode file --n 50000
docker compose run --rm minio-init 'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD && mc cp /opt/project/data/orders_history.jsonl local/lake/bronze/history/ && mc cp /opt/project/data/restaurants.json local/lake/bronze/referentiel/'
```

**4. Lancer les parties :**

```powershell
# Parties 1 à 3
docker exec jupyter spark-submit src/part1_cluster.py
docker exec jupyter spark-submit src/part2_rdd.py
docker exec jupyter spark-submit src/part3_sql.py

# Partie 4 : le producteur et Spark tournent en parallèle
docker exec -d jupyter python3 producer/producer.py --mode kafka --rate 20 --log outputs/producer_part4.log
docker exec jupyter spark-submit src/part4_streaming.py --duration 1200

# Partie 5 : lancer, laisser le producteur seul 2 minutes, puis relancer
docker exec -d jupyter python3 producer/producer.py --mode kafka --rate 20 --accel 5 --log outputs/producer_part5.log
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 900 --tag run1
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 600 --tag run2
docker exec jupyter spark-submit src/part5_verify.py --tag apres_redemarrage

# Partie 6
docker exec jupyter spark-submit src/part6_graphframes.py
docker exec jupyter spark-shell --master spark://spark-master:7077 -i /opt/project/graphx/GraphXAnalysis.scala
docker exec jupyter spark-submit src/part6_compare_viz.py
```

[`scripts/run_all.ps1`](scripts/run_all.ps1) enchaîne toutes ces étapes en 1 h 15 environ. Le détail de chaque étape est dans [`docs/GUIDE_DEPLOIEMENT.md`](docs/GUIDE_DEPLOIEMENT.md).

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8090 |
| Spark UI de l'application en cours | http://localhost:4050 |
| Console MinIO | http://localhost:9101 |
| JupyterLab | http://localhost:8888 |

<details>
<summary>Versions utilisées</summary>

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) |
| Apache Kafka | 3.8.0, mode KRaft (sans ZooKeeper) |
| Connecteur Kafka | spark-sql-kafka-0-10 3.5.3, kafka-clients 3.4.1 |
| Accès S3A à MinIO | hadoop-aws 3.3.4, aws-java-sdk-bundle 1.12.262 |
| Delta Lake | delta-spark 3.2.1 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 |
| GraphX | 3.5.3, inclus dans Spark |
| Python (conteneur) | jupyterlab 4.2.5, kafka-python 2.0.2, pandas 2.2.3, pyarrow 17, matplotlib 3.9.2, networkx 3.3 |

</details>

<details>
<summary>Options du générateur <code>producer.py</code></summary>

| Option | Effet |
|---|---|
| `--mode restaurants` | écrit `data/restaurants.json` (200 restaurants, 4 villes) |
| `--mode file --n 50000` | écrit `data/orders_history.jsonl` (du 8 au 15 novembre 2026) |
| `--mode kafka --rate 20` | publie 20 événements par seconde dans `orders` |
| `--accel 5` | fait avancer l'horloge métier cinq fois plus vite |
| `--log fichier` | journalise les événements retardés |

</details>

## Structure du dépôt

```
docker-compose.yml     Kafka, MinIO, Spark Master, 2 Workers, Jupyter
.env.example           modèle des identifiants MinIO
docker/spark/          image Spark et configuration (S3A, Delta)
producer/              générateur de commandes
data/                  référentiel des 200 restaurants
src/                   scripts PySpark des six parties
graphx/                analyse GraphX en Scala
interface/             tableau de bord web (serveur Python + page HTML)
outputs/               sorties des exécutions, qui servent de preuves
scripts/               lancement complet et outils du rapport (PowerShell)
docs/                  guide de déploiement, explication simple, captures
report/                rapport, guide illustré, figures et captures
presentation/          diapositives de la soutenance
```

<details>
<summary>Organisation du bucket <code>lake</code></summary>

```
lake/
  bronze/history/            historique (Partie 2)
  bronze/referentiel/        restaurants.json
  bronze/orders_raw/         messages bruts lus dans Kafka (Partie 4)
  silver/orders_history/     Parquet nettoyé, partitionné par ville (Partie 3)
  silver/orders_clean/       Parquet du flux, partitionné par ville et date (Partie 5)
  gold/kpi_city_10min/       Delta Lake : commandes et CA par fenêtre de 10 minutes
  gold/cancel_rate_sliding/  taux d'annulation, fenêtre glissante
  gold/courier_sessions/     sessions de travail des livreurs
  gold/graph_analysis/       sommets, arêtes, degrés, motifs, PageRank
  checkpoints/               points de reprise de Structured Streaming
```

</details>

## Sécurité

- Les identifiants de MinIO sont lus dans `.env`. Ce fichier est exclu par [`.gitignore`](.gitignore), seul [`.env.example`](.env.example) est publié.
- L'interface web n'écoute que sur `localhost`.
- La pile Docker est prévue pour un usage local : Kafka n'est pas chiffré et JupyterLab s'ouvre sans mot de passe. Ne l'exposez pas sur Internet.

## Problèmes rencontrés

| Symptôme | Cause | Solution |
|---|---|---|
| `state/.../1.delta does not exist` (Partie 4) | sans checkpoint partagé, chaque executor utilise son propre `/tmp` | un `checkpointLocation` dans MinIO pour chaque requête |
| `No resolvable bootstrap urls` après une mise en veille | le DNS interne de Docker ne répond plus | relancer la requête, qui reprend à son checkpoint |
| Workers perdus (`Not receiving heartbeat`) | mémoire de Docker saturée par d'autres conteneurs | arrêter les conteneurs inutiles |

## Limites connues

- Les données viennent d'un générateur : elles ne disent rien d'un vrai marché.
- La table Gold ne couvre que cinq fenêtres, de 13 h 50 à 14 h 40, à cause d'une mise en veille du PC pendant l'exécution.
- L'état du dédoublonnage n'est jamais purgé. `dropDuplicatesWithinWatermark` réglerait ce point.
- L'interface web ne lit pas encore la table Gold en direct.

## Documents

- [Rapport complet (PDF)](report/Rapport_FastFood_BigData.pdf)
- [Présentation de la soutenance (PowerPoint)](presentation/Presentation_FastFood_BigData.pptx)
- [Guide de déploiement illustré (PDF)](report/Guide_Deploiement_FastFood.pdf)

## Auteur

BOUHMALA Achraf, [@axhraf40](https://github.com/axhraf40)
