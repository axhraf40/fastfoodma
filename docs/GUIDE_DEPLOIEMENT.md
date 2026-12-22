# Guide de déploiement : FastFood.ma (Spark, Kafka, MinIO)

Ce guide installe la pile sur un PC Windows et lance les six parties du projet. Comptez environ 30 minutes pour la première installation (téléchargement des images) et environ 1 h 15 pour tout exécuter.

## 1. Prérequis

| Élément | Version testée | Remarque |
|---|---|---|
| Windows 10/11 avec WSL 2 | Windows 11 | |
| Docker Desktop | 29.4 | au moins 6 Go de RAM disponibles pour la VM Docker |
| Espace disque | 8 Go libres | images Spark (~2 Go), Kafka, MinIO |
| PowerShell | 5.1 | toutes les commandes ci-dessous |
| Python sur l'hôte (facultatif) | 3.11 | interface web, producteur lancé depuis l'hôte et rapport Word |
| Microsoft Word (facultatif) | 2016+ | seulement pour exporter le rapport en PDF |

Avant de commencer, arrêtez les autres conteneurs gourmands (Airflow, Airbyte...). Avec moins de 5 Go libres dans la VM, le DNS interne de Docker échoue et Spark perd ses Workers.

```powershell
docker ps --format "{{.Names}}"
```

### Environnement Python côté hôte (facultatif)

Spark, PySpark et tous les jars sont dans l'image Docker. Sur Windows, un environnement virtuel suffit pour lancer le producteur depuis l'hôte et régénérer le rapport :

```powershell
python -m venv .venv
```

```powershell
.\.venv\Scripts\pip install -r requirements.txt
```

Producteur depuis l'hôte (Kafka est publié sur `localhost:29092`) :

```powershell
.\.venv\Scripts\python producer\producer.py --mode kafka --rate 20 --bootstrap localhost:29092
```

## 2. Construire et démarrer la pile

Depuis le dossier du projet :

```powershell
git clone https://github.com/axhraf40/fastfoodma.git
cd fastfoodma
```

Créez votre fichier `.env` et choisissez les identifiants de MinIO (le fichier n'est jamais envoyé sur GitHub) :

```powershell
copy .env.example .env
```

```powershell
docker compose up -d --build
```

Le premier `--build` télécharge Spark 3.5.3 et ajoute les jars Kafka, S3A, Delta Lake 3.2.1 et GraphFrames 0.8.4 (voir `docker/spark/Dockerfile`).

Vérifiez l'état :

```powershell
docker compose ps -a
```

Résultat attendu : `kafka` et `fastfood-minio` en *healthy*, `spark-master`, `spark-worker-1`, `spark-worker-2`, `jupyter` en *Up*, et `kafka-init`, `minio-init` en *Exited (0)* (ils ont créé le topic `orders` à 3 partitions et le bucket `lake`).

## 3. Interfaces web

| Service | Adresse | Identifiants |
|---|---|---|
| Spark Master (2 Workers ALIVE) | http://localhost:8090 | - |
| Spark UI de l'application en cours | http://localhost:4050 | - |
| Console MinIO | http://localhost:9101 | identifiants du fichier `.env` |
| JupyterLab | http://localhost:8888 | - |
| Spark History Server (option) | http://localhost:18080 | - |

Les ports 8090 et 9100/9101 remplacent 8080 et 9000/9001, déjà pris sur la machine de développement. Pour démarrer le History Server :

```powershell
docker compose --profile history up -d spark-history
```

## 4. Lancer les six parties

Toutes les commandes Spark tournent dans le conteneur `jupyter`, qui porte le driver.

### Partie 1 : cluster

```powershell
docker exec jupyter spark-submit src/part1_cluster.py
```

Affiche la version de Spark, le master, l'appName et `defaultParallelism = 4`.

### Données d'historique

```powershell
docker exec jupyter python3 producer/producer.py --mode restaurants
```

```powershell
docker exec jupyter python3 producer/producer.py --mode file --n 50000
```

```powershell
docker compose run --rm minio-init 'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD && mc cp /opt/project/data/orders_history.jsonl local/lake/bronze/history/ && mc cp /opt/project/data/restaurants.json local/lake/bronze/referentiel/'
```

### Parties 2 et 3 : batch

```powershell
docker exec jupyter spark-submit src/part2_rdd.py
```

```powershell
docker exec jupyter spark-submit src/part3_sql.py
```

```powershell
docker exec jupyter spark-submit src/part3_bench.py
```

### Partie 4 : streaming (18 minutes)

Démarrez le producteur en arrière-plan (20 événements par seconde), puis la requête :

```powershell
docker exec -d jupyter bash -c "cd /opt/project && python3 producer/producer.py --mode kafka --rate 20 --log outputs/producer_part4.log"
```

```powershell
docker exec jupyter spark-submit src/part4_streaming.py --duration 1080
```

```powershell
docker exec jupyter pkill -f "producer.py --mode kafka"
```

### Partie 5 : pipeline, arrêt et reprise

```powershell
docker exec -d jupyter bash -c "cd /opt/project && python3 producer/producer.py --mode kafka --rate 20 --accel 5 --log outputs/producer_part5.log"
```

```powershell
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 900 --tag run1
```

Pendant l'arrêt (attendez au moins 2 minutes), regardez le retard du groupe :

```powershell
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline
```

Redémarrez : le pipeline reprend au bon offset grâce au checkpoint.

```powershell
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 600 --tag run2
```

Arrêtez le producteur, laissez le pipeline vider le topic, puis vérifiez (relecture Delta, `DESCRIBE HISTORY`, doublons, offsets) :

```powershell
docker exec jupyter pkill -f "producer.py --mode kafka"
```

```powershell
docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 300 --tag run3_drain
```

```powershell
docker exec jupyter spark-submit src/part5_verify.py --tag apres_redemarrage
```

### Partie 6 : graphes

```powershell
docker exec jupyter spark-submit src/part6_graphframes.py
```

```powershell
docker exec jupyter spark-shell --master spark://spark-master:7077 -i /opt/project/graphx/GraphXAnalysis.scala
```

```powershell
docker exec jupyter spark-submit src/part6_compare_viz.py
```

### Contenu du lac

```powershell
docker compose run --rm minio-init 'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc ls --recursive local/lake/'
```

Le script suivant enchaîne toutes ces étapes :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\run_all.ps1
```

## 5. Où trouver les résultats

| Dossier | Contenu |
|---|---|
| `outputs/` | sorties texte et JSON de chaque partie (preuves pour le rapport) |
| `report/captures/` | captures Spark UI et MinIO |
| `report/figures/` | graphiques de la Partie 6 |
| `s3a://lake/` (MinIO) | couches bronze, silver, gold et checkpoints |

## 6. Régénérer le rapport

```powershell
python report/build_docx.py "chemin\vers\modele.docx"
```

```powershell
powershell -ExecutionPolicy Bypass -File scripts\word_finalize.ps1
```

Le modèle Word n'est pas fourni dans le dépôt : il faut le vôtre. Le premier script reprend sa mise en page et lit les chiffres dans `outputs/`. Le second ouvre le fichier dans Word, met à jour la table des matières et exporte le PDF (Word met environ 2 minutes à ouvrir le fichier). Pour la page de garde : `$env:FF_STUDENTS="NOM1 Prénom|NOM2 Prénom"` et `$env:FF_SUPERVISOR="Dr. ..."` avant le premier script.

## 7. Arrêter et nettoyer

Arrêter en gardant les données (topic Kafka, bucket MinIO) :

```powershell
docker compose stop
```

Tout supprimer, volumes compris (efface le lac MinIO) :

```powershell
docker compose down -v
```

## 8. Problèmes connus

| Symptôme | Cause | Solution |
|---|---|---|
| Docker Desktop : « remove ...\dockerInference : The file cannot be accessed by the system » | socket laissé par un plantage de Docker | quitter Docker Desktop, renommer `%LOCALAPPDATA%\Docker\run` (et `%LOCALAPPDATA%\docker-secrets-engine` si cité), relancer ; ou redémarrer le PC |
| `No resolvable bootstrap urls given in bootstrap.servers` | DNS interne Docker saturé (VM à court de mémoire) | libérer de la RAM puis relancer la requête : elle reprend depuis son checkpoint |
| `Lost executor ... Not receiving heartbeat` | Workers sans mémoire | idem ; Spark recalcule les partitions perdues grâce au lineage |
| `state/.../1.delta does not exist` | requête avec état sans checkpoint partagé | toutes les requêtes du projet ont un `checkpointLocation` sur MinIO |
| Port déjà utilisé au `docker compose up` | autre projet sur 8080, 9000... | modifier la partie gauche du mapping `ports:` dans `docker-compose.yml` |
| Fenêtres Gold absentes après une mise en veille | la requête Gold s'est arrêtée avant d'écrire les fenêtres fermées | relancer `part5_pipeline.py` quelques minutes |
