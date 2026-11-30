# FastFood.ma â€“ Pipeline temps rÃ©el Spark / Kafka / MinIO + analyse de graphes

Projet Ã‰cosystÃ¨me Big Data 2 (5Ã¨me annÃ©e EMSI) : commandes de repas Ã©mises dans Kafka,
traitÃ©es avec Spark (SparkCore, Spark SQL, Structured Streaming, GraphX, GraphFrames) et
stockÃ©es dans un Data Lake MinIO (Bronze / Silver / Gold, Parquet puis Delta Lake).

```
producer.py â”€â”€â–º Kafka (topic orders, 3 partitions, KRaft) â”€â”€â–º Spark Structured Streaming â”€â”€â–º MinIO s3a://lake
                                                               (Master + 2 Workers)          bronze â†’ silver â†’ gold
```

## 1. Versions et dÃ©pendances

| Composant | Version | Remarque |
|---|---|---|
| Apache Spark | 3.5.3 (Scala 2.12, Java 17, Python 3.10) | image `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu`, mÃªme image pour Master, Workers et Jupyter |
| Apache Kafka | 3.8.0 (mode KRaft, sans ZooKeeper) | image `apache/kafka:3.8.0` |
| MinIO | `minio/minio:latest` = RELEASE.2025-09-07 | client `mc` RELEASE.2025-08-13 inclus dans l'image (les images MinIO ne sont plus publiées par version sur Docker Hub) |
| spark-sql-kafka-0-10 | 3.5.3 | + kafka-clients 3.4.1, commons-pool2 2.11.1, spark-token-provider-kafka |
| hadoop-aws / aws-java-sdk-bundle | 3.3.4 / 1.12.262 | accÃ¨s S3A Ã  MinIO |
| Delta Lake | delta-spark 3.2.1 (+ delta-storage 3.2.1) | compatible Spark 3.5 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 | jar du dÃ©pÃ´t spark-packages ; le module Python est lu depuis le jar (PYTHONPATH) |
| GraphX | spark-graphx 3.5.3 (inclus dans Spark) | code Scala exÃ©cutÃ© via `spark-shell -i` |
| Python (conteneur) | jupyterlab 4.2.5, kafka-python 2.0.2, pandas 2.2.3, pyarrow 17, matplotlib 3.9.2, networkx 3.3 | |

Tous les jars sont tÃ©lÃ©chargÃ©s depuis Maven Central / spark-packages au `docker build`
(voir [docker/spark/Dockerfile](docker/spark/Dockerfile)) : aucune rÃ©solution `--packages`
au lancement, les executors ont donc les mÃªmes jars que le driver.

## 2. Arborescence

```
docker-compose.yml            Kafka, kafka-init, MinIO, minio-init, Spark Master, 2 Workers, Jupyter, (History Server)
docker/spark/                 Dockerfile + spark-defaults.conf (S3A, Delta, event log)
producer/producer.py          gÃ©nÃ©rateur (modes restaurants | file | kafka), retards ~5 %, doublons ~2 %
data/restaurants.json         rÃ©fÃ©rentiel (200 restaurants, JSON Lines)
src/common.py                 SparkSession, schÃ©mas StructType, chemins du lac
src/part1_cluster.py          Partie 1 â€“ SparkSession sur spark://spark-master:7077
src/part2_rdd.py              Partie 2 â€“ RDD : filter, reduceByKey, aggregateByKey, takeOrdered, lineage
src/part3_sql.py              Partie 3 â€“ DataFrame/SQL, jointure, UDF vs when, Parquet Silver, explain(True)
src/part4_streaming.py        Partie 4 â€“ Kafka â†’ console / Bronze JSON / complete / watermark
src/part5_pipeline.py         Partie 5 â€“ dÃ©doublonnage, jointure stream-static, Silver, fenÃªtres, Gold Delta
src/part5_verify.py           Partie 5 â€“ relecture Delta, DESCRIBE HISTORY, offsets du checkpoint, doublons
src/part6_graphframes.py      Partie 6 â€“ GraphFrames (PySpark) : graphe, degrÃ©s, motifs, exports
graphx/GraphXAnalysis.scala   Partie 6 â€“ GraphX (Scala) : VertexId Long, degrees, connectedComponents, pageRank
src/part6_compare_viz.py      Partie 6 â€“ comparaison des degrÃ©s GraphX/GraphFrames + figures
scripts/                      scripts de lancement PowerShell
outputs/                      sorties texte/JSON des exÃ©cutions (preuves)
report/                       rapport (HTML â†’ PDF), figures et captures
```

## 3. Lancement

PrÃ©requis : Docker Desktop (â‰ˆ 5 Go de RAM libres pour la pile), PowerShell.

```powershell
docker compose up -d --build          # construit l'image Spark puis dÃ©marre la pile
docker compose ps                     # kafka-init et minio-init doivent finir en "Exited (0)"
```

Interfaces (ports hÃ´te ; 8080/9000 Ã©taient dÃ©jÃ  pris sur la machine de dÃ©veloppement) :

| Service | URL |
|---|---|
| Spark Master UI (2 Workers) | http://localhost:8090 |
| Spark UI de l'application en cours | http://localhost:4040 |
| Spark History Server (option) | `docker compose --profile history up -d spark-history` puis http://localhost:18080 |
| Console MinIO (minioadmin / minioadmin) | http://localhost:9101 |
| JupyterLab | http://localhost:8888 |

Le topic `orders` (3 partitions) et le bucket `lake` sont crÃ©Ã©s automatiquement par
`kafka-init` et `minio-init`. Toutes les commandes Spark s'exÃ©cutent dans le conteneur
`jupyter` (driver en mode client) :

```powershell
# Partie 1
docker exec jupyter spark-submit src/part1_cluster.py

# DonnÃ©es : rÃ©fÃ©rentiel + historique (50 000 Ã©vÃ©nements) puis copie dans le lac
docker exec jupyter python3 producer/producer.py --mode restaurants
docker exec jupyter python3 producer/producer.py --mode file --n 50000
docker compose run --rm minio-init "mc alias set local http://minio:9000 minioadmin minioadmin && mc cp /opt/project/data/orders_history.jsonl local/lake/bronze/history/ && mc cp /opt/project/data/restaurants.json local/lake/bronze/referentiel/"

# Parties 2 et 3
docker exec jupyter spark-submit src/part2_rdd.py
docker exec jupyter spark-submit src/part3_sql.py

# Partie 4 (20 Ã©vÃ©nements/s, temps rÃ©el) : producteur + streaming en parallÃ¨le
docker exec -d jupyter python3 producer/producer.py --mode kafka --rate 20 --log outputs/producer_part4.log
docker exec jupyter spark-submit src/part4_streaming.py --duration 1200

# Partie 5 : pipeline, arrÃªt, 2 min de production sans consommateur, redÃ©marrage
docker exec -d jupyter python3 producer/producer.py --mode kafka --rate 20 --accel 5 --log outputs/producer_part5.log
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 900 --tag run1
docker exec jupyter spark-submit src/part5_verify.py --tag avant_redemarrage
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline
#   ... attendre 2 minutes (le producteur continue) ...
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 600 --tag run2
docker exec jupyter spark-submit src/part5_verify.py --tag apres_redemarrage

# Partie 6
docker exec jupyter spark-submit src/part6_graphframes.py
docker exec jupyter spark-shell --master spark://spark-master:7077 -i /opt/project/graphx/GraphXAnalysis.scala
docker exec jupyter spark-submit src/part6_compare_viz.py

# Contenu du lac
docker compose run --rm minio-init "mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null && mc ls --recursive local/lake/"
```

L'enchaÃ®nement complet est scriptÃ© dans [scripts/run_all.ps1](scripts/run_all.ps1).

### Options du producteur

| Option | Effet |
|---|---|
| `--mode restaurants` | Ã©crit `data/restaurants.json` (200 restaurants, 4 villes) |
| `--mode file --n 50000` | Ã©crit `data/orders_history.jsonl` (historique du 8 au 15/11/2026) |
| `--mode kafka --rate 20` | publie 20 Ã©vÃ©nements/s dans `orders` (clÃ© = `order_id`) |
| `--accel 5` | horloge mÃ©tier 5Ã— plus rapide (une fenÃªtre de 10 min se ferme en 2 min rÃ©elles) ; utilisÃ© en Partie 5 pour obtenir des fenÃªtres et sessions fermÃ©es en quelques minutes |
| `--log fichier` | journalise les Ã©vÃ©nements retardÃ©s (`LATE ... retard_min=...`) et des statistiques |

## 4. Rapport

- `report/Rapport_FastFood_BigData.docx` et `.pdf` : rapport complet (mise en page du modèle EMSI).
- Régénération : `python report/build_docx.py "<modèle.docx>"` (lit `outputs/` et `report/captures|figures`),
  puis `.\scripts\word_finalize.ps1` (met à jour la table des matières et exporte le PDF avec Word).
- Captures des interfaces : `scripts/cdp_capture.ps1` (Edge headless piloté par DevTools).

## 5. Problèmes rencontrés et contournements

| Symptôme | Cause | Solution |
|---|---|---|
| Tâches perdues `state/.../1.delta does not exist` (Partie 4) | requêtes console avec état sans checkpoint : Spark utilise un `/tmp` local à chaque executor | `checkpointLocation` sur `s3a://lake/checkpoints/...` pour toutes les requêtes |
| `No resolvable bootstrap urls` après une mise en veille | DNS interne Docker saturé (VM à court de mémoire) | redémarrer la requête (reprise par checkpoint) ; en dernier recours ajouter les IP de `kafka`/`minio` dans `/etc/hosts` des conteneurs Spark |
| Workers perdus (`Not receiving heartbeat`) | mémoire de la VM Docker saturée par d'autres conteneurs | arrêter les conteneurs inutiles ; Spark recalcule les partitions perdues grâce au lineage |

## 6. Organisation du bucket `lake`

```
lake/
  bronze/history/            orders_history.jsonl (Partie 2)
  bronze/referentiel/        restaurants.json
  bronze/orders_raw/         JSON bruts lus dans Kafka (Partie 4)
  silver/orders_history/     Parquet nettoyÃ©, partitionnÃ© par city (Partie 3)
  silver/orders_clean/       Parquet streaming nettoyÃ© + enrichi, partitionnÃ© par city/date (Partie 5)
  gold/kpi_city_10min/       Delta Lake : KPI fenÃªtre tumbling 10 min (Partie 5)
  gold/cancel_rate_sliding/  Parquet : taux d'annulation fenÃªtre glissante 10/5 min
  gold/courier_sessions/     Parquet : sessions de travail des livreurs (session_window 5 min)
  gold/graph_analysis/       Parquet : sommets, arÃªtes, degrÃ©s, motifs, PageRank, composantes (Partie 6)
  checkpoints/               checkpoints Structured Streaming
```
