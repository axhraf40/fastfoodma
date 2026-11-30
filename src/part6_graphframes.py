"""Partie 6 - Analyse de graphe clients-commandes-restaurants-livreurs avec GraphFrames (PySpark).

Usage : spark-submit src/part6_graphframes.py
Ecrit sous lake/gold/graph_analysis/ : vertices, edges, classements, motifs, concentrations,
sous-ensemble de comparaison (subset_edges) et degres GraphFrames sur ce sous-ensemble.
"""
import time

from graphframes import GraphFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (GOLD_GRAPH, RESTAURANT_SCHEMA, SILVER_CLEAN, SILVER_HISTORY, banner,
                    get_spark, save_json, timer)

spark = get_spark("FastFood-Part6-GraphFrames")
sc = spark.sparkContext
sc.setCheckpointDir("s3a://lake/checkpoints/graphframes")
times, out = {}, {}
COLS = ["order_id", "customer_id", "restaurant_id", "courier_id", "city", "status", "event_time"]

# --------------------------------------------------------------------------- 1. donnees
hist = spark.read.parquet(SILVER_HISTORY).select(*COLS).withColumn("source", F.lit("batch"))
try:
    stream = spark.read.parquet(SILVER_CLEAN).select(*COLS).withColumn("source", F.lit("streaming"))
    events = hist.unionByName(stream)
except Exception:
    events = hist
events = events.dropDuplicates(["order_id", "status"]).cache()
restaurants = spark.read.schema(RESTAURANT_SCHEMA).json("s3a://lake/bronze/referentiel/restaurants.json")

# Controle des cles manquantes
quality = events.agg(
    F.count("*").alias("evenements"),
    F.sum(F.col("customer_id").isNull().cast("int")).alias("customer_null"),
    F.sum(F.col("restaurant_id").isNull().cast("int")).alias("restaurant_null"),
    F.sum(((F.col("status").isin("PICKED_UP", "DELIVERED")) & F.col("courier_id").isNull()).cast("int")).alias("courier_null_apres_prise_en_charge"),
).first().asDict()
unknown_rest = events.join(restaurants, "restaurant_id", "left_anti").select("restaurant_id").distinct().count()
quality["restaurants_hors_referentiel"] = unknown_rest
out["qualite"] = quality
banner("Controle qualite des cles"); print(quality)

# Une ligne par commande : statut final, horodatage de creation, livreur
rank = F.when(F.col("status") == "DELIVERED", 4).when(F.col("status") == "CANCELLED", 3) \
        .when(F.col("status") == "PICKED_UP", 2).otherwise(1)
w = Window.partitionBy("order_id").orderBy(rank.desc(), F.col("event_time").desc())
orders = (events.withColumn("rk", F.row_number().over(w))
          .groupBy("order_id")
          .agg(F.first("customer_id", True).alias("customer_id"),
               F.first("restaurant_id", True).alias("restaurant_id"),
               F.max("courier_id").alias("courier_id"),
               F.first("city", True).alias("city"),
               F.min("event_time").alias("created_at"),
               F.max(F.when(F.col("rk") == 1, F.col("status"))).alias("final_status"),
               F.first("source", True).alias("source"))
          .filter(F.col("customer_id").isNotNull() & F.col("restaurant_id").isNotNull())
          .cache())
out["nb_commandes"] = orders.count()

# --------------------------------------------------------------------------- sommets
v_customer = orders.groupBy("customer_id").agg(F.first("city").alias("city")).select(
    F.concat(F.lit("customer:"), "customer_id").alias("id"), F.lit("customer").alias("type"),
    F.col("customer_id").alias("label"), "city", F.lit(None).cast("string").alias("category"))
v_order = orders.select(F.concat(F.lit("order:"), "order_id").alias("id"), F.lit("order").alias("type"),
                        F.col("order_id").alias("label"), "city", F.lit(None).cast("string").alias("category"))
v_rest = restaurants.select(F.concat(F.lit("restaurant:"), "restaurant_id").alias("id"),
                            F.lit("restaurant").alias("type"), F.col("restaurant_id").alias("label"), "city", "category")
v_courier = orders.filter(F.col("courier_id").isNotNull()).groupBy("courier_id").agg(F.first("city").alias("city")).select(
    F.concat(F.lit("courier:"), "courier_id").alias("id"), F.lit("courier").alias("type"),
    F.col("courier_id").alias("label"), "city", F.lit(None).cast("string").alias("category"))
vertices = v_customer.unionByName(v_order).unionByName(v_rest).unionByName(v_courier).dropDuplicates(["id"]).cache()

# --------------------------------------------------------------------------- 2. aretes
attrs = ["city", F.col("final_status").alias("status"), F.col("created_at").alias("event_time")]
e_placed = orders.select(F.concat(F.lit("customer:"), "customer_id").alias("src"),
                         F.concat(F.lit("order:"), "order_id").alias("dst"), F.lit("PLACED").alias("relationship"), *attrs)
e_rest = orders.select(F.concat(F.lit("order:"), "order_id").alias("src"),
                       F.concat(F.lit("restaurant:"), "restaurant_id").alias("dst"),
                       F.lit("FROM_RESTAURANT").alias("relationship"), *attrs)
e_courier = orders.filter(F.col("courier_id").isNotNull()).select(
    F.concat(F.lit("order:"), "order_id").alias("src"), F.concat(F.lit("courier:"), "courier_id").alias("dst"),
    F.lit("HANDLED_BY").alias("relationship"), *attrs)
edges = e_placed.unionByName(e_rest).unionByName(e_courier).dropDuplicates(["src", "dst", "relationship"]).cache()
# aretes dont une extremite n'existe pas (cle orpheline)
orphans = edges.join(vertices.select(F.col("id").alias("dst")), "dst", "left_anti").count()
out["aretes_orphelines"] = orphans

with timer("gf_build_graph", times):
    g = GraphFrame(vertices, edges)
    out["nb_sommets"] = g.vertices.count()
    out["nb_aretes"] = g.edges.count()
out["sommets_par_type"] = {r["type"]: r["count"] for r in vertices.groupBy("type").count().collect()}
out["aretes_par_type"] = {r["relationship"]: r["count"] for r in edges.groupBy("relationship").count().collect()}
banner("Graphe FastFood.ma"); print(out["sommets_par_type"], out["aretes_par_type"])

# --------------------------------------------------------------------------- 3. degres
with timer("gf_degrees_full", times):
    deg = g.degrees.join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left").fillna(0) \
           .join(vertices.select("id", "type", "label", "city", "category"), "id").cache()
    deg.count()
top_rest = deg.filter("type = 'restaurant'").orderBy(F.desc("inDegree")).limit(10)
top_cour = deg.filter("type = 'courier'").orderBy(F.desc("inDegree")).limit(10)
top_cust = deg.filter("type = 'customer'").orderBy(F.desc("outDegree")).limit(10)
for name, df in [("restaurants", top_rest), ("livreurs", top_cour), ("clients", top_cust)]:
    banner(f"Top 10 {name} (nombre de commandes associees)"); df.show(truncate=False)
    out[f"top_{name}"] = [r.asDict() for r in df.collect()]

# --------------------------------------------------------------------------- 4. motifs
with timer("gf_motif_client_commande_restaurant", times):
    m1 = (g.find("(c)-[e1]->(o); (o)-[e2]->(r)")
          .filter("e1.relationship = 'PLACED' AND e2.relationship = 'FROM_RESTAURANT'")
          .select(F.col("c.label").alias("customer_id"), F.col("o.label").alias("order_id"),
                  F.col("r.label").alias("restaurant_id"), F.col("r.category").alias("category"),
                  F.col("o.city").alias("city"), F.col("e1.status").alias("status"))).cache()
    out["motif_client_commande_restaurant"] = m1.count()
with timer("gf_motif_commande_livreur", times):
    m2 = (g.find("(o)-[e]->(l)").filter("e.relationship = 'HANDLED_BY'")
          .select(F.col("o.label").alias("order_id"), F.col("l.label").alias("courier_id"),
                  F.col("o.city").alias("city"), F.col("e.status").alias("status"))).cache()
    out["motif_commande_livreur"] = m2.count()

by_city = (m1.groupBy("city").agg(F.count("*").alias("parcours_client_resto"),
                                  F.countDistinct("customer_id").alias("clients"),
                                  F.countDistinct("restaurant_id").alias("restaurants"),
                                  F.sum((F.col("status") == "DELIVERED").cast("int")).alias("livrees"),
                                  F.sum((F.col("status") == "CANCELLED").cast("int")).alias("annulees"))
           .join(m2.groupBy("city").agg(F.count("*").alias("parcours_commande_livreur"),
                                        F.countDistinct("courier_id").alias("livreurs")), "city")
           .withColumn("commandes_par_livreur", F.round(F.col("parcours_commande_livreur") / F.col("livreurs"), 1))
           .orderBy(F.desc("parcours_client_resto")))
banner("Repartition des motifs par ville"); by_city.show(truncate=False)
out["motifs_par_ville"] = [r.asDict() for r in by_city.collect()]

# Concentrations qui meritent une verification (z-score > 3 dans sa ville) :
def zscore(df, key, label):
    stats = df.groupBy("city").agg(F.avg("n").alias("mu"), F.stddev("n").alias("sigma"))
    return (df.join(stats, "city").withColumn("zscore", F.round((F.col("n") - F.col("mu")) / F.col("sigma"), 2))
            .filter("zscore > 3").withColumn("entite", F.lit(label)).select("entite", "city", F.col(key).alias("id"), "n", "zscore"))


conc = (zscore(m2.groupBy("city", "courier_id").agg(F.count("*").alias("n")), "courier_id", "livreur")
        .unionByName(zscore(m1.groupBy("city", "customer_id").agg(F.count("*").alias("n")), "customer_id", "client"))
        .unionByName(zscore(m1.groupBy("city", "restaurant_id").agg(F.count("*").alias("n")), "restaurant_id", "restaurant"))
        .orderBy(F.desc("zscore")))
banner("Concentrations atypiques (z-score > 3, a verifier - pas une preuve de fraude)")
conc.show(20, truncate=False)
out["concentrations"] = [r.asDict() for r in conc.limit(30).collect()]
repeat = (m1.groupBy("city", "customer_id", "restaurant_id").agg(F.count("*").alias("n"))
          .filter("n >= 4").orderBy(F.desc("n")))
out["client_meme_restaurant_4plus"] = [r.asDict() for r in repeat.limit(15).collect()]

# --------------------------------------------------------------------------- 6. sous-ensemble de comparaison
subset_edges = edges.filter(F.col("city") == "Rabat").select("src", "dst", "relationship")
subset_ids = subset_edges.select(F.col("src").alias("id")).union(subset_edges.select(F.col("dst").alias("id"))).distinct()
subset_vertices = vertices.join(subset_ids, "id")
subset_edges.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/subset_edges")
subset_vertices.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/subset_vertices")
sub_e = spark.read.parquet(f"{GOLD_GRAPH}/subset_edges").cache(); sub_e.count()
sub_v = spark.read.parquet(f"{GOLD_GRAPH}/subset_vertices").cache(); sub_v.count()
t0 = time.perf_counter()
gs = GraphFrame(sub_v, sub_e)
deg_sub = gs.degrees.join(gs.inDegrees, "id", "left").join(gs.outDegrees, "id", "left").fillna(0)
deg_sub.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/degrees_subset_graphframes")
times["gf_degrees_subset_rabat"] = round(time.perf_counter() - t0, 3)
out["subset"] = {"ville": "Rabat", "sommets": sub_v.count(), "aretes": sub_e.count()}

# --------------------------------------------------------------------------- 7. exports Parquet
with timer("gf_exports_parquet", times):
    vertices.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/vertices")
    edges.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/edges")
    deg.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/degrees_graphframes")
    deg.filter("type in ('restaurant','courier','customer')").withColumn(
        "rang", F.row_number().over(Window.partitionBy("type").orderBy(F.desc("degree")))) \
        .filter("rang <= 20").write.mode("overwrite").parquet(f"{GOLD_GRAPH}/classements")
    m1.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/motif_client_commande_restaurant")
    m2.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/motif_commande_livreur")
    by_city.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/motifs_par_ville")
    conc.write.mode("overwrite").parquet(f"{GOLD_GRAPH}/concentrations")

# donnees pour la visualisation (petites, collectees cote driver)
out["viz_hot_courier_edges"] = [r.asDict() for r in m2.filter(F.col("courier_id") == out["top_livreurs"][0]["label"])
                                .join(m1.select("order_id", "customer_id", "restaurant_id"), "order_id")
                                .limit(120).collect()]
out["timings_s"] = times
out["app_id"] = sc.applicationId
save_json("part6_graphframes.json", out)
print("Temps (s) :", times)
spark.stop()
