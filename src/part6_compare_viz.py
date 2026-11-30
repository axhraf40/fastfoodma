"""Partie 6 - Comparaison GraphX / GraphFrames sur le sous-ensemble identique + visualisations.

A lancer apres part6_graphframes.py puis graphx/GraphXAnalysis.scala.
"""
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import networkx as nx  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import GOLD_GRAPH, OUTPUTS, PROJECT, banner, get_spark, save_json  # noqa: E402

FIG = f"{PROJECT}/report/figures"
os.makedirs(FIG, exist_ok=True)
spark = get_spark("FastFood-Part6-Compare", cores=2)
out = {}

# --------------------------------------------------------------- comparaison des degres
gf = spark.read.parquet(f"{GOLD_GRAPH}/degrees_subset_graphframes").select(
    "id", F.col("degree").alias("deg_gf"), F.col("inDegree").alias("in_gf"), F.col("outDegree").alias("out_gf"))
gx = spark.read.parquet(f"{GOLD_GRAPH}/degrees_subset_graphx").select(
    "id", F.col("degree").alias("deg_gx"), F.col("inDegree").alias("in_gx"), F.col("outDegree").alias("out_gx"))
cmp = gf.join(gx, "id", "full_outer")
out["comparaison"] = {
    "sommets_graphframes": gf.count(),
    "sommets_graphx": gx.count(),
    "sommets_communs": cmp.filter("deg_gf is not null and deg_gx is not null").count(),
    "ecarts_degree": cmp.filter("deg_gf <> deg_gx or deg_gf is null or deg_gx is null").count(),
    "ecarts_in": cmp.filter("in_gf <> in_gx").count(),
    "ecarts_out": cmp.filter("out_gf <> out_gx").count(),
    "somme_degres_gf": gf.agg(F.sum("deg_gf")).first()[0],
    "somme_degres_gx": gx.agg(F.sum("deg_gx")).first()[0],
}
banner("Comparaison des degres (sous-ensemble Rabat)"); print(out["comparaison"])
out["comparaison_top10"] = [r.asDict() for r in cmp.orderBy(F.desc("deg_gf")).limit(10).collect()]

gx_t = {r["mesure"]: r["secondes"] for r in spark.read.parquet(f"{GOLD_GRAPH}/timings_graphx").collect()}
gf_t = json.load(open(f"{OUTPUTS}/part6_graphframes.json"))["timings_s"]
out["timings_graphx"] = gx_t
out["timings_graphframes"] = gf_t

# --------------------------------------------------------------- centralite GraphX
pr = spark.read.parquet(f"{GOLD_GRAPH}/pagerank_graphx")
out["pagerank_top_par_type"] = {
    t: [r.asDict() for r in pr.filter(F.col("type") == t).orderBy(F.desc("pagerank")).limit(5)
        .select("id", "city", F.round("pagerank", 3).alias("pagerank")).collect()]
    for t in ["restaurant", "courier", "customer", "order"]}
cc = spark.read.parquet(f"{GOLD_GRAPH}/connected_components_graphx")
sizes = cc.groupBy("component").count().orderBy(F.desc("count"))
out["composantes"] = {"nombre": sizes.count(),
                      "plus_grandes": [r["count"] for r in sizes.limit(8).collect()]}
out["composantes_par_ville"] = [r.asDict() for r in cc.filter("type='restaurant'").groupBy("city")
                                .agg(F.countDistinct("component").alias("composantes_contenant_des_restaurants"))
                                .orderBy("city").collect()]
save_json("part6_compare.json", out)

# --------------------------------------------------------------- figures
gfj = json.load(open(f"{OUTPUTS}/part6_graphframes.json"))
mv = sorted(gfj["motifs_par_ville"], key=lambda d: -d["parcours_client_resto"])
cities = [d["city"] for d in mv]
fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
axes[0].bar(cities, [d["parcours_client_resto"] for d in mv], color="#2a6fdb")
axes[0].set_title("Motifs client -> commande -> restaurant")
axes[1].bar(cities, [d["commandes_par_livreur"] for d in mv], color="#e07b39")
axes[1].set_title("Commandes par livreur (motif commande -> livreur)")
taux = [d["annulees"] / max(d["parcours_client_resto"], 1) * 100 for d in mv]
axes[2].bar(cities, taux, color="#c0392b"); axes[2].set_title("Taux d'annulation (%)")
for ax in axes:
    ax.spines[["top", "right"]].set_visible(False); ax.tick_params(axis="x", labelsize=9)
fig.tight_layout(); fig.savefig(f"{FIG}/p6_motifs_par_ville.png", dpi=150); plt.close(fig)

# livreurs par ville : part des commandes de chaque livreur (concentration)
m2 = spark.read.parquet(f"{GOLD_GRAPH}/motif_commande_livreur").groupBy("city", "courier_id").count().toPandas()
fig, axes = plt.subplots(1, 4, figsize=(14, 3.6), sharey=True)
for ax, city in zip(axes, ["Casablanca", "Rabat", "Marrakech", "Tanger"]):
    d = m2[m2.city == city].sort_values("count", ascending=False)
    colors = ["#c0392b" if c == d.iloc[0].courier_id and d.iloc[0]["count"] > 2 * d["count"].median() else "#7f8c8d"
              for c in d.courier_id]
    ax.bar(range(len(d)), d["count"], color=colors)
    ax.set_title(f"{city} ({len(d)} livreurs)", fontsize=10); ax.set_xticks([])
    ax.spines[["top", "right"]].set_visible(False)
axes[0].set_ylabel("commandes prises en charge")
fig.suptitle("Commandes par livreur (degre entrant du sommet courier), trie par ville", fontsize=11)
fig.tight_layout(); fig.savefig(f"{FIG}/p6_livreurs_par_ville.png", dpi=150); plt.close(fig)

# sous-graphe d'un motif autour du livreur le plus central
edges = gfj["viz_hot_courier_edges"][:60]
G = nx.DiGraph()
courier = edges[0]["courier_id"] if edges else "?"
for e in edges:
    o, c, r = f"order:{e['order_id']}", f"customer:{e['customer_id']}", f"restaurant:{e['restaurant_id']}"
    G.add_edge(c, o, rel="PLACED"); G.add_edge(o, r, rel="FROM_RESTAURANT"); G.add_edge(o, f"courier:{courier}", rel="HANDLED_BY")
color = {"customer": "#3498db", "order": "#bdc3c7", "restaurant": "#27ae60", "courier": "#c0392b"}
size = {"customer": 60, "order": 25, "restaurant": 260, "courier": 700}
fig, ax = plt.subplots(figsize=(9, 7))
pos = nx.spring_layout(G, seed=7, k=0.35)
types = [n.split(":")[0] for n in G.nodes]
nx.draw_networkx_edges(G, pos, ax=ax, alpha=0.25, arrows=False)
nx.draw_networkx_nodes(G, pos, ax=ax, node_color=[color[t] for t in types], node_size=[size[t] for t in types])
nx.draw_networkx_labels(G, pos, {n: n.split(":")[1] for n in G.nodes if n.startswith(("courier", "restaurant"))},
                        font_size=7, ax=ax)
for t, c in color.items():
    ax.scatter([], [], color=c, label=t, s=60)
ax.legend(loc="lower left", fontsize=8, frameon=False)
ax.set_title(f"Motif client -> commande -> restaurant / commande -> livreur {courier} (60 commandes)")
ax.axis("off"); fig.tight_layout(); fig.savefig(f"{FIG}/p6_motif_livreur.png", dpi=150); plt.close(fig)
print("Figures ecrites dans", FIG)
spark.stop()
