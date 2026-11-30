"""Partie 4 - Structured Streaming depuis Kafka : console, Bronze JSON, agregats, watermark.

Usage : spark-submit src/part4_streaming.py --duration 1200
(producer.py --mode kafka --rate 20 doit tourner en parallele)
"""
import argparse
import json
import time

from pyspark.sql import functions as F

from common import (BRONZE_RAW, CHECKPOINTS, KAFKA_BOOTSTRAP, ORDER_SCHEMA, OUTPUTS,
                    banner, get_spark)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=1200, help="duree d'execution (s)")
ap.add_argument("--trigger", default="10 seconds")
args = ap.parse_args()

spark = get_spark("FastFood-Part4-Streaming", cores=2)
# Les requetes console avec etat (complete / watermark) ont aussi besoin d'un checkpoint sur un
# stockage partage : sans cela Spark utilise un dossier /tmp local, invisible des autres executors.
RUN_ID = time.strftime("%Y%m%d%H%M%S")
CK4 = f"{CHECKPOINTS}/part4_console_{RUN_ID}"

# 1. Source Kafka (table infinie : chaque message = une nouvelle ligne)
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", "orders")
            .option("startingOffsets", "latest")
            .load())

# 2. value (binaire) -> colonnes typees avec from_json et le schema de la Partie 3
parsed = (kafka_df
          .select(F.col("value").cast("string").alias("json"),
                  F.col("partition"), F.col("offset"),
                  F.col("timestamp").alias("kafka_ts"))
          .withColumn("o", F.from_json("json", ORDER_SCHEMA))
          .select("o.*", "partition", "offset", "kafka_ts"))

# 3. Flux brut -> console (append)
q_console = (parsed.select("order_id", "city", "status", "amount_mad", "courier_id", "event_time", "partition", "offset")
             .writeStream.queryName("p4_console_raw").format("console")
             .option("checkpointLocation", f"{CK4}/console_raw")
             .outputMode("append").option("numRows", 8).option("truncate", False)
             .trigger(processingTime=args.trigger).start())

# 4. Flux brut JSON -> Bronze (checkpoint dedie)
q_bronze = (kafka_df.select(F.col("key").cast("string").alias("key"),
                            F.col("value").cast("string").alias("value"),
                            "topic", "partition", "offset", "timestamp")
            .writeStream.queryName("p4_bronze_orders_raw").format("json")
            .option("path", BRONZE_RAW)
            .option("checkpointLocation", f"{CHECKPOINTS}/bronze_orders_raw")
            .outputMode("append").trigger(processingTime="30 seconds").start())

# 5. Nombre de commandes par ville et statut -> console (complete)
q_counts = (parsed.groupBy("city", "status").count().orderBy("city", "status")
            .writeStream.queryName("p4_counts_city_status").format("console")
            .option("checkpointLocation", f"{CK4}/counts_city_status")
            .outputMode("complete").option("numRows", 20).option("truncate", False)
            .trigger(processingTime=args.trigger).start())

# 6. Watermark de 10 minutes sur event_time + agregat fenetre de 5 min par ville
wm = (parsed.withWatermark("event_time", "10 minutes")
      .groupBy(F.window("event_time", "5 minutes"), "city").count())
q_wm = (wm.writeStream.queryName("p4_watermark_window").format("console")
        .option("checkpointLocation", f"{CK4}/watermark_window")
        .outputMode("update").option("numRows", 12).option("truncate", False)
        .trigger(processingTime=args.trigger).start())

# Journal des evenements tardifs : retard = horodatage Kafka - event_time
late_log = open(f"{OUTPUTS}/part4_late_events.log", "w")


def log_late(batch_df, batch_id):
    wm_value = q_wm.lastProgress["eventTime"].get("watermark") if q_wm.lastProgress else None
    late = (batch_df.withColumn("retard_min", (F.col("kafka_ts").cast("long") - F.col("event_time").cast("long")) / 60)
            .filter("retard_min > 1").select("order_id", "status", "city", "event_time", "kafka_ts", "retard_min")
            .collect())
    for r in late:
        verdict = "IGNORE par l'agregat (event_time < watermark)" if wm_value and \
            r.event_time.strftime("%Y-%m-%dT%H:%M:%S") < wm_value[:19] else "accepte (dans le watermark)"
        late_log.write(f"batch={batch_id} watermark={wm_value} order_id={r.order_id} status={r.status} "
                       f"event_time={r.event_time:%Y-%m-%dT%H:%M:%SZ} recu={r.kafka_ts:%Y-%m-%dT%H:%M:%SZ} "
                       f"retard_min={r.retard_min:.1f} -> {verdict}\n")
    late_log.flush()


q_late = (parsed.writeStream.queryName("p4_late_detector").foreachBatch(log_late)
          .option("checkpointLocation", f"{CK4}/late_detector")
          .trigger(processingTime=args.trigger).start())

banner(f"Partie 4 : {len(spark.streams.active)} requetes actives pendant {args.duration}s")
progress_f = open(f"{OUTPUTS}/part4_progress.jsonl", "w")
t0, seen = time.time(), set()
while time.time() - t0 < args.duration:
    time.sleep(5)
    for q in spark.streams.active:
        for p in q.recentProgress:
            key = (p["name"], p["batchId"])
            if key not in seen:
                seen.add(key)
                progress_f.write(json.dumps(p) + "\n")
    progress_f.flush()

for q in spark.streams.active:
    q.stop()
progress_f.close(); late_log.close()
print("Partie 4 terminee")
spark.stop()
