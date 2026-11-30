"""Partie 5 - Verifications : relecture Gold Delta, DESCRIBE HISTORY, checkpoints/offsets,
absence de doublon/perte avant et apres redemarrage.

Usage : spark-submit src/part5_verify.py --tag avant_arret
"""
import argparse
import json

from kafka import KafkaConsumer, TopicPartition
from pyspark.sql import functions as F

from common import (CHECKPOINTS, GOLD_CANCEL, GOLD_KPI, GOLD_SESSIONS, KAFKA_BOOTSTRAP,
                    SILVER_CLEAN, banner, get_spark, save_json)

ap = argparse.ArgumentParser()
ap.add_argument("--tag", default="check")
args = ap.parse_args()

spark = get_spark("FastFood-Part5-Verify", cores=2)
sc = spark.sparkContext
out = {"tag": args.tag}

# --- Gold Delta : relecture batch + historique ------------------------------------
banner("Gold Delta - lake/gold/kpi_city_10min (relecture batch)")
gold = spark.read.format("delta").load(GOLD_KPI)
gold.orderBy(F.desc("window_start"), "city").show(16, truncate=False)
out["gold_rows"] = gold.count()
out["gold_sample"] = [r.asDict() for r in gold.orderBy(F.desc("window_start"), "city").limit(16).collect()]
out["gold_by_city"] = [r.asDict() for r in gold.groupBy("city").agg(
    F.count("*").alias("fenetres"), F.sum("nb_commandes").alias("commandes"),
    F.round(F.sum("ca_mad"), 2).alias("ca_mad")).orderBy("city").collect()]

banner("DESCRIBE HISTORY (table Delta Gold)")
hist = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`")
hist.select("version", "timestamp", "operation", "operationParameters", "operationMetrics").show(30, truncate=60)
out["delta_history"] = [{k: (str(v) if v is not None else None) for k, v in r.asDict().items()
                         if k in ("version", "timestamp", "operation", "operationParameters", "operationMetrics")}
                        for r in hist.collect()]

# --- Silver : pas de doublon --------------------------------------------------------
banner("Silver - lake/silver/orders_clean")
silver = spark.read.parquet(SILVER_CLEAN)
out["silver_rows"] = silver.count()
out["silver_distinct_order_status"] = silver.select("order_id", "status").distinct().count()
out["silver_duplicates"] = out["silver_rows"] - out["silver_distinct_order_status"]
print(f"lignes={out['silver_rows']} distinct(order_id,status)={out['silver_distinct_order_status']} "
      f"doublons={out['silver_duplicates']}")
silver.groupBy("city").count().orderBy("city").show()
out["silver_by_city"] = [r.asDict() for r in silver.groupBy("city").count().orderBy("city").collect()]

for name, path in [("cancel_rate_sliding", GOLD_CANCEL), ("courier_sessions", GOLD_SESSIONS)]:
    try:
        df = spark.read.parquet(path)
        out[f"{name}_rows"] = df.count()
        order_col = "window_start" if name == "cancel_rate_sliding" else "duree_session_min"
        sample = df.orderBy(F.desc(order_col)).limit(12)
        banner(name); sample.show(truncate=False)
        out[f"{name}_sample"] = [r.asDict() for r in sample.collect()]
    except Exception as e:  # pas encore de fenetre fermee
        out[f"{name}_rows"] = 0
        print(name, "vide :", str(e)[:120])

# --- Checkpoint : offsets / commits ------------------------------------------------
jvm = sc._jvm
conf = sc._jsc.hadoopConfiguration()
ck = f"{CHECKPOINTS}/silver_orders_clean"
fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(ck), conf)


def read_dir(sub):
    p = jvm.org.apache.hadoop.fs.Path(f"{ck}/{sub}")
    files = [s.getPath().getName() for s in fs.listStatus(p) if s.getPath().getName().isdigit()]
    files = sorted(files, key=int)
    last = files[-1]
    stream = fs.open(jvm.org.apache.hadoop.fs.Path(f"{ck}/{sub}/{last}"))
    content = jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8")
    stream.close()
    return files, content


off_files, last_off = read_dir("offsets")
com_files, _ = read_dir("commits")
banner(f"checkpoints/silver_orders_clean/offsets (dernier fichier = {off_files[-1]})")
print(last_off)
out["checkpoint_offsets_files"] = off_files
out["checkpoint_commits_files"] = com_files
out["checkpoint_last_offset_file"] = last_off
out["checkpoint_source_offsets"] = json.loads(last_off.strip().splitlines()[-1])

# --- Kafka : fin de log et offsets commites du groupe ------------------------------------
c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id="fastfood-pipeline", enable_auto_commit=False)
tps = [TopicPartition("orders", p) for p in sorted(c.partitions_for_topic("orders"))]
ends = c.end_offsets(tps)
out["kafka_log_end_offsets"] = {str(tp.partition): ends[tp] for tp in tps}
out["kafka_group_committed"] = {str(tp.partition): c.committed(tp) for tp in tps}
out["kafka_total_messages"] = sum(ends.values())
print("Kafka log-end-offsets :", out["kafka_log_end_offsets"])
print("Groupe fastfood-pipeline :", out["kafka_group_committed"])
c.close()

save_json(f"part5_verify_{args.tag}.json", out)
spark.stop()
