"""Partie 3 - Spark SQL et DataFrames : schema explicite, SQL, jointure, UDF, Parquet, Catalyst."""
import io
from contextlib import redirect_stdout

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import (BRONZE_HISTORY, BRONZE_REF, ORDER_SCHEMA, RESTAURANT_SCHEMA,
                    SILVER_HISTORY, banner, get_spark, save_json, timer)

spark = get_spark("FastFood-Part3-SparkSQL")
sc = spark.sparkContext
times, results = {}, {}


def explain_str(df, mode="extended"):
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def rows(df, n=50):
    return [r.asDict() for r in df.limit(n).collect()]


# 1. Lecture avec schema explicite (pas d'inference => pas de passe supplementaire sur les donnees)
orders = spark.read.schema(ORDER_SCHEMA).json(BRONZE_HISTORY)
restaurants = spark.read.schema(RESTAURANT_SCHEMA).json(BRONZE_REF)
orders.printSchema()
with timer("df_count_total", times):
    results["total_events"] = orders.count()

delivered = orders.filter(F.col("status") == "DELIVERED")

# 2a. CA par ville - API DataFrame
with timer("df_ca_par_ville", times):
    ca_df = (delivered.groupBy("city")
             .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
                  F.count("*").alias("nb_livrees"),
                  F.round(F.avg("amount_mad"), 2).alias("panier_moyen"))
             .orderBy(F.desc("ca_mad")))
    ca_rows = rows(ca_df)
banner("CA par ville - API DataFrame")
ca_df.show(truncate=False)
results["ca_par_ville_df"] = ca_rows

# 2b. Meme calcul en SQL
orders.createOrReplaceTempView("orders")
restaurants.createOrReplaceTempView("restaurants")
with timer("sql_ca_par_ville", times):
    ca_sql = spark.sql("""
        SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad, COUNT(*) AS nb_livrees,
               ROUND(AVG(amount_mad), 2) AS panier_moyen
        FROM orders WHERE status = 'DELIVERED'
        GROUP BY city ORDER BY ca_mad DESC""")
    sql_rows = rows(ca_sql)
banner("CA par ville - Spark SQL")
ca_sql.show(truncate=False)
results["ca_par_ville_sql"] = sql_rows
results["df_equals_sql"] = ca_rows == sql_rows

# 3. Jointure avec le referentiel : CA par categorie et par ville
joined = delivered.join(restaurants.select("restaurant_id", "category", F.col("name").alias("restaurant_name")),
                        on="restaurant_id", how="inner")
ca_cat = (joined.groupBy("city", "category")
          .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"), F.count("*").alias("nb"))
          .orderBy("city", F.desc("ca_mad")))
with timer("df_join_ca_categorie_ville", times):
    results["ca_categorie_ville"] = rows(ca_cat, 100)
banner("CA par categorie et par ville")
ca_cat.show(40, truncate=False)

# 6. explain(True) sur la jointure (broadcast automatique : referentiel < 10 Mo)
results["explain_join_broadcast"] = explain_str(ca_cat)
print(results["explain_join_broadcast"])
# Variante pour comparer : broadcast desactive => SortMergeJoin
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
results["explain_join_sortmerge"] = explain_str(
    delivered.join(restaurants.select("restaurant_id", "category"), "restaurant_id").groupBy("city", "category").agg(F.sum("amount_mad")), "formatted")
with timer("df_join_sortmerge", times):
    delivered.join(restaurants.select("restaurant_id", "category"), "restaurant_id").groupBy("city", "category").agg(F.sum("amount_mad")).collect()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
with timer("df_join_broadcast", times):
    delivered.join(restaurants.select("restaurant_id", "category"), "restaurant_id").groupBy("city", "category").agg(F.sum("amount_mad")).collect()


# 4. UDF Python distance_band vs expression native when/otherwise
@F.udf(returnType=StringType())
def distance_band(distance_km):
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


def distance_band_native(col):
    return (F.when(col < 2, "court").when(col <= 5, "moyen").when(col.isNotNull(), "long"))


big = orders.crossJoin(spark.range(8).withColumnRenamed("id", "rep"))   # 400k lignes pour mesurer
with timer("udf_python_distance_band", times):
    udf_res = big.withColumn("band", distance_band("distance_km")).groupBy("band").count().collect()
with timer("native_when_distance_band", times):
    nat_res = big.withColumn("band", distance_band_native(F.col("distance_km"))).groupBy("band").count().collect()
results["udf_vs_native_same_result"] = sorted(map(tuple, udf_res)) == sorted(map(tuple, nat_res))
results["distance_band_counts_x8"] = sorted([r.asDict() for r in nat_res], key=lambda d: d["band"])
results["explain_udf"] = explain_str(orders.withColumn("band", distance_band("distance_km")).select("order_id", "band"), "simple")
results["explain_native"] = explain_str(orders.withColumn("band", distance_band_native(F.col("distance_km"))).select("order_id", "band"), "simple")
banner("UDF Python vs when/otherwise")
print(results["explain_udf"]); print(results["explain_native"])

# 5. Resultat nettoye -> Parquet Silver partitionne par city
clean = (orders.dropDuplicates(["order_id", "status"])
         .filter(F.col("order_id").isNotNull() & F.col("city").isNotNull())
         .join(F.broadcast(restaurants.select("restaurant_id", "category")), "restaurant_id", "left")
         .withColumn("distance_band", distance_band_native(F.col("distance_km")))
         .withColumn("date", F.to_date("event_time")))
with timer("write_silver_parquet", times):
    clean.write.mode("overwrite").partitionBy("city").parquet(SILVER_HISTORY)
results["silver_rows"] = spark.read.parquet(SILVER_HISTORY).count()
results["duplicates_removed"] = results["total_events"] - results["silver_rows"]
print(f"Silver : {results['silver_rows']} lignes ({results['duplicates_removed']} doublons supprimes)")

results["timings_s"] = times
results["app_id"] = sc.applicationId
save_json("part3_sql.json", results)
with open("/opt/project/outputs/part3_explain.txt", "w") as f:
    f.write("=== explain(True) jointure commandes x restaurants (broadcast auto) ===\n")
    f.write(results["explain_join_broadcast"])
    f.write("\n=== explain('formatted') meme jointure, autoBroadcastJoinThreshold=-1 ===\n")
    f.write(results["explain_join_sortmerge"])
    f.write("\n=== UDF Python ===\n" + results["explain_udf"])
    f.write("\n=== when/otherwise ===\n" + results["explain_native"])
print("Temps (s) :", times)
spark.stop()
