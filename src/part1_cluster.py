"""Partie 1 - SparkSession connectee au Master standalone + verification MinIO/Kafka."""
from common import LAKE, banner, get_spark, save_json

spark = get_spark("FastFood-Part1-Cluster")
sc = spark.sparkContext

# On attend l'enregistrement des executors (1 par Worker) avant de lire defaultParallelism
import time
for _ in range(30):
    if sc._jsc.sc().getExecutorMemoryStatus().size() >= 3:   # driver + 2 executors
        break
    time.sleep(1)

banner("Partie 1 - informations du cluster")
info = {
    "spark_version": spark.version,
    "master": sc.master,
    "app_name": sc.appName,
    "application_id": sc.applicationId,
    "default_parallelism": sc.defaultParallelism,
    "executors": [e for e in sc._jsc.sc().getExecutorMemoryStatus().keySet().toString()
                  .strip("Set()").split(", ")],
}
for k, v in info.items():
    print(f"{k:22s}: {v}")

# Petit job distribue : chaque partition renvoie le nom d'hote de l'executor qui la traite
hosts = (sc.parallelize(range(sc.defaultParallelism * 4), sc.defaultParallelism * 4)
         .map(lambda _: __import__("socket").gethostname()).distinct().collect())
info["executor_hosts"] = sorted(hosts)
print(f"{'executor_hosts':22s}: {sorted(hosts)}")

# Le bucket lake est accessible via S3A
fs = sc._jvm.org.apache.hadoop.fs.FileSystem.get(sc._jvm.java.net.URI(LAKE), sc._jsc.hadoopConfiguration())
info["bucket_lake_exists"] = fs.exists(sc._jvm.org.apache.hadoop.fs.Path(LAKE + "/"))
print(f"{'bucket_lake_exists':22s}: {info['bucket_lake_exists']}")

save_json("part1_cluster.json", info)
spark.stop()
