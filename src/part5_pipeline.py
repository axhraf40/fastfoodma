"""Partie 5 - Pipeline de production Spark-Kafka : Silver Parquet, fenetres, Gold Delta Lake.

Usage : spark-submit src/part5_pipeline.py --run-seconds 600 --tag run1
Le script s'arrete proprement apres --run-seconds (query.stop()) : en le relancant, chaque
requete reprend exactement a l'offset enregistre dans son checkpoint.
"""
import argparse
import json
import time

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common import (CHECKPOINTS, GOLD_CANCEL, GOLD_KPI, GOLD_SESSIONS, KAFKA_BOOTSTRAP,
                    ORDER_SCHEMA, OUTPUTS, RESTAURANT_SCHEMA, SILVER_CLEAN, banner, get_spark)

ap = argparse.ArgumentParser()
ap.add_argument("--run-seconds", type=int, default=600)
ap.add_argument("--tag", default="run")
ap.add_argument("--max-offsets", type=int, default=5000)
args = ap.parse_args()

spark = get_spark("FastFood-Part5-Pipeline", cores=4,
                  extra={"spark.sql.streaming.stateStore.stateSchemaCheck": "true"})
GROUP_ID = "fastfood-pipeline"


# --- Offsets -> consumer group Kafka ---------------------------------------------
# Spark ne s'appuie PAS sur les offsets commites dans Kafka : la verite est dans le
# checkpoint. On recopie neanmoins les offsets traites dans le groupe "fastfood-pipeline"
# pour pouvoir suivre le lag avec kafka-consumer-groups.sh --describe.
class OffsetCommitter(StreamingQueryListener):
    def __init__(self):
        self.consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=GROUP_ID,
                                      enable_auto_commit=False)

    def onQueryStarted(self, event):
        print(f"[listener] query demarree : {event.name} id={event.id} runId={event.runId}")

    def onQueryProgress(self, event):
        p = event.progress
        if p.name != "p5_silver_orders_clean" or not p.sources:
            return
        end = json.loads(p.sources[0].endOffset)["orders"]
        self.consumer.commit({TopicPartition("orders", int(part)): OffsetAndMetadata(off, None)
                              for part, off in end.items()})

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] query terminee : id={event.id}")


spark.streams.addListener(OffsetCommitter())

# --- Source ---------------------------------------------------------------------
events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
          .option("subscribe", "orders")
          .option("startingOffsets", "earliest")          # utilise seulement au 1er demarrage
          .option("maxOffsetsPerTrigger", args.max_offsets)
          .option("failOnDataLoss", "true")
          .load()
          .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
          .select("o.*"))

# 1. Nettoyage + dedoublonnage combine au watermark
clean = (events
         .filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull() & F.col("city").isNotNull())
         .withWatermark("event_time", "10 minutes")
         .dropDuplicates(["order_id", "status"]))

# 2. Enrichissement : jointure stream-static + distance_band (expression native)
restaurants = spark.read.schema(RESTAURANT_SCHEMA).json("s3a://lake/bronze/referentiel/restaurants.json")
enriched = (clean.join(F.broadcast(restaurants.select("restaurant_id", "category",
                                                      F.col("name").alias("restaurant_name"))),
                       "restaurant_id", "left")
            .withColumn("distance_band", F.when(F.col("distance_km") < 2, "court")
                        .when(F.col("distance_km") <= 5, "moyen").otherwise("long"))
            .withColumn("date", F.to_date("event_time")))

# 3. Sink Silver : Parquet partitionne par city et date
q_silver = (enriched.writeStream.queryName("p5_silver_orders_clean").format("parquet")
            .option("path", SILVER_CLEAN)
            .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders_clean")
            .partitionBy("city", "date").outputMode("append")
            .trigger(processingTime="20 seconds").start())

# 4a. Tumbling 10 min : nombre de commandes et CA par ville  -> 5. Gold Delta Lake
kpi = (clean.groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
       .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("nb_livrees"),
            F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0.0)), 2).alias("ca_mad"),
            F.count("*").alias("nb_evenements"))
       .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
               "nb_commandes", "nb_livrees", "ca_mad", "nb_evenements"))
q_gold = (kpi.writeStream.queryName("p5_gold_kpi_city_10min").format("delta")
          .option("checkpointLocation", f"{CHECKPOINTS}/gold_kpi_city_10min")
          .outputMode("append").trigger(processingTime="20 seconds").start(GOLD_KPI))

# 4b. Sliding 10 min / 5 min : taux d'annulation par ville
cancel = (clean.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
          .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_creees"),
               F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulees"))
          .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"), "city",
                  "nb_creees", "nb_annulees",
                  F.round(F.col("nb_annulees") / F.greatest(F.col("nb_creees"), F.lit(1)), 4).alias("taux_annulation")))
q_cancel = (cancel.writeStream.queryName("p5_sliding_cancel_rate").format("parquet")
            .option("path", GOLD_CANCEL)
            .option("checkpointLocation", f"{CHECKPOINTS}/sliding_cancel_rate")
            .outputMode("append").trigger(processingTime="20 seconds").start())

# 4c. Session window (inactivite 5 min) par livreur : duree de la session de travail
sessions = (clean.filter(F.col("courier_id").isNotNull())
            .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id", "city")
            .agg(F.count("*").alias("nb_evenements"),
                 F.min("event_time").alias("premier_evt"), F.max("event_time").alias("dernier_evt"))
            .select("courier_id", "city", F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                    "nb_evenements",
                    F.round((F.col("s.end").cast("long") - F.col("s.start").cast("long")) / 60, 1).alias("duree_session_min")))
q_sessions = (sessions.writeStream.queryName("p5_courier_sessions").format("parquet")
              .option("path", GOLD_SESSIONS)
              .option("checkpointLocation", f"{CHECKPOINTS}/courier_sessions")
              .outputMode("append").trigger(processingTime="20 seconds").start())

# --- Boucle de supervision ----------------------------------------------------------
banner(f"Partie 5 [{args.tag}] : {len(spark.streams.active)} requetes, arret dans {args.run_seconds}s")
prog = open(f"{OUTPUTS}/part5_progress_{args.tag}.jsonl", "w")
t0, seen = time.time(), set()
while time.time() - t0 < args.run_seconds:
    time.sleep(10)
    for q in spark.streams.active:
        if q.exception():
            raise RuntimeError(f"{q.name}: {q.exception()}")
        for p in q.recentProgress:
            if (p["name"], p["batchId"]) not in seen:
                seen.add((p["name"], p["batchId"]))
                prog.write(json.dumps(p) + "\n")
                if p["name"] == "p5_silver_orders_clean" and p["numInputRows"]:
                    s = p["sources"][0]
                    print(f"[silver] batch={p['batchId']} rows={p['numInputRows']} "
                          f"start={s['startOffset']} end={s['endOffset']} wm={p['eventTime'].get('watermark')}")
    prog.flush()

# Arret propre : les offsets du dernier micro-batch termine sont dans checkpoints/.../commits
for q in spark.streams.active:
    q.stop()
prog.close()
print(f"Partie 5 [{args.tag}] arretee proprement")
spark.stop()
