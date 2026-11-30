"""Partie 2 - Traitement batch avec SparkCore (RDD) sur l'historique de commandes."""
import json

from common import BRONZE_HISTORY, banner, get_spark, save_json, timer

spark = get_spark("FastFood-Part2-RDD")
sc = spark.sparkContext
times, results = {}, {}

# 1. Chargement + parsing (transformations : rien ne s'execute encore)
raw = sc.textFile(BRONZE_HISTORY)                        # transformation (lazy)
orders = raw.map(json.loads)                              # transformation (lazy)

with timer("count_total", times):
    results["total_events"] = orders.count()             # ACTION -> job 0
print("Evenements lus :", results["total_events"])

# 2. filter : seulement les commandes livrees
delivered = orders.filter(lambda o: o["status"] == "DELIVERED").cache()   # transformation (lazy)

# 3. CA total par ville : map + reduceByKey (shuffle)
ca_city = delivered.map(lambda o: (o["city"], o["amount_mad"])).reduceByKey(lambda a, b: a + b)

# 4. Panier moyen : somme et nombre en UN seul passage (aggregateByKey)
sum_count = delivered.map(lambda o: (o["city"], o["amount_mad"])).aggregateByKey(
    (0.0, 0),
    lambda acc, v: (acc[0] + v, acc[1] + 1),             # dans une partition
    lambda a, b: (a[0] + b[0], a[1] + b[1]))              # entre partitions (apres shuffle)
avg_basket = sum_count.mapValues(lambda sc_: (round(sc_[0], 2), sc_[1], round(sc_[0] / sc_[1], 2)))

with timer("rdd_ca_par_ville", times):
    ca = dict(ca_city.collect())                          # ACTION
with timer("rdd_panier_moyen", times):
    basket = sorted(avg_basket.collect(), key=lambda kv: -kv[1][0])   # ACTION

banner("CA total et panier moyen par ville (commandes DELIVERED)")
print(f"{'ville':12s} {'CA (MAD)':>14s} {'nb livrees':>11s} {'panier moyen':>13s}")
table = []
for city, (s, n, avg) in basket:
    print(f"{city:12s} {s:14,.2f} {n:11d} {avg:13.2f}")
    table.append({"city": city, "ca_mad": s, "nb_livrees": n, "panier_moyen": avg})
results["ca_panier_par_ville"] = table

# 5. Top 5 restaurants par nombre de commandes livrees (takeOrdered)
with timer("rdd_top5_restaurants", times):
    top5 = (delivered.map(lambda o: (o["restaurant_id"], 1))
            .reduceByKey(lambda a, b: a + b)
            .takeOrdered(5, key=lambda kv: -kv[1]))       # ACTION
banner("Top 5 restaurants (commandes livrees)")
for rid, n in top5:
    print(f"{rid}: {n}")
results["top5_restaurants"] = [{"restaurant_id": r, "nb_livrees": n} for r, n in top5]

# 6. Lineage
banner("Lineage (toDebugString) de avg_basket")
lineage = avg_basket.toDebugString().decode("utf-8")
print(lineage)
results["lineage_avg_basket"] = lineage
results["lineage_top5"] = (delivered.map(lambda o: (o["restaurant_id"], 1))
                           .reduceByKey(lambda a, b: a + b).toDebugString().decode("utf-8"))
results["transformations"] = ["textFile", "map(json.loads)", "filter", "map", "reduceByKey",
                              "aggregateByKey", "mapValues", "cache (marquage)"]
results["actions"] = ["count", "collect", "takeOrdered"]
results["timings_s"] = times
results["num_partitions_input"] = raw.getNumPartitions()
results["app_id"] = sc.applicationId
save_json("part2_rdd.json", results)
print("Temps (s) :", times)
spark.stop()
