# Enchainement complet du projet FastFood.ma (PowerShell, depuis la racine du depot).
# Duree totale ~1 h 15 (Parties 4 et 5 tournent en temps reel).
$ErrorActionPreference = "Stop"
function Spark($script, $log) {
  docker exec jupyter bash -c "cd /opt/project && spark-submit $script > outputs/$log 2> outputs/$($log -replace '\.\w+$','')_stderr.log"
}
function Mc($cmd) { docker compose run --rm minio-init "mc alias set local http://minio:9000 `$MINIO_ROOT_USER `$MINIO_ROOT_PASSWORD >/dev/null && $cmd" }

docker compose up -d --build
docker compose --profile history up -d spark-history
New-Item -ItemType Directory -Force outputs, report\captures | Out-Null

# --- Jalon 1 -----------------------------------------------------------------
Spark "src/part1_cluster.py" "part1_console.txt"
docker exec jupyter python3 producer/producer.py --mode restaurants
docker exec jupyter python3 producer/producer.py --mode file --n 50000 --log outputs/producer_file.log
Mc "mc cp /opt/project/data/orders_history.jsonl local/lake/bronze/history/ && mc cp /opt/project/data/restaurants.json local/lake/bronze/referentiel/"
Spark "src/part2_rdd.py" "part2_console.txt"
Spark "src/part3_sql.py" "part3_console.txt"
Spark "src/part3_bench.py" "part3_bench_console.txt"

# --- Partie 4 : producteur temps reel (20 evt/s) + streaming 18 min ---------------------
docker exec -d jupyter bash -c "cd /opt/project && python3 producer/producer.py --mode kafka --rate 20 --log outputs/producer_part4.log"
Spark "src/part4_streaming.py --duration 1080" "part4_console.log"
docker exec jupyter pkill -f "producer.py --mode kafka"

# --- Partie 5 : pipeline, arret, 2 min sans consommateur, reprise --------------------------
docker exec -d jupyter bash -c "cd /opt/project && python3 producer/producer.py --mode kafka --rate 20 --accel 5 --log outputs/producer_part5.log"
Spark "src/part5_pipeline.py --run-seconds 900 --tag run1" "part5_run1.log"
Spark "src/part5_verify.py --tag avant_redemarrage" "part5_verify_avant.txt"
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline | Out-File -Encoding utf8 outputs/part5_consumer_group_avant.txt
Start-Sleep -Seconds 120          # le producteur continue d'ecrire pendant l'arret
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline | Out-File -Encoding utf8 outputs/part5_consumer_group_pendant_arret.txt
Spark "src/part5_pipeline.py --run-seconds 600 --tag run2" "part5_run2.log"
docker exec jupyter pkill -f "producer.py --mode kafka"
Spark "src/part5_pipeline.py --run-seconds 120 --tag run3_drain" "part5_run3.log"
Spark "src/part5_verify.py --tag apres_redemarrage" "part5_verify_apres.txt"
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline | Out-File -Encoding utf8 outputs/part5_consumer_group_apres.txt

# --- Partie 6 ------------------------------------------------------------------------
Spark "src/part6_graphframes.py" "part6_graphframes.txt"
docker exec jupyter bash -c "cd /opt/project && spark-shell --master spark://spark-master:7077 -i graphx/GraphXAnalysis.scala > outputs/part6_graphx.txt 2> outputs/part6_graphx_stderr.log"
Spark "src/part6_compare_viz.py" "part6_compare.txt"

Mc "mc ls --recursive local/lake/" | Out-File -Encoding utf8 outputs/mc_ls_recursive_lake.txt
