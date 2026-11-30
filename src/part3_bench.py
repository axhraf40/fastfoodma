"""Partie 3 (complement) - mesures repetees RDD vs DataFrame vs SQL, UDF Python vs when/otherwise.

Chaque mesure est repetee 5 fois sur des donnees deja lues (cache), on garde la mediane :
les temps ne contiennent donc ni le demarrage des executors ni la lecture S3.
"""
import json
import statistics
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common import BRONZE_HISTORY, ORDER_SCHEMA, banner, get_spark, save_json

spark = get_spark("FastFood-Part3-Benchmark")
sc = spark.sparkContext
REP = 5

lines = sc.textFile(BRONZE_HISTORY).cache(); lines.count()
df = spark.read.schema(ORDER_SCHEMA).json(BRONZE_HISTORY).cache(); df.count()
df.createOrReplaceTempView("orders")
big = df.crossJoin(spark.range(8).withColumnRenamed("rep", "r")).cache(); big.count()   # 400 000 lignes


def bench(fn):
    ts = []
    for _ in range(REP):
        t0 = time.perf_counter(); fn(); ts.append(time.perf_counter() - t0)
    return {"median_s": round(statistics.median(ts), 3), "min_s": round(min(ts), 3), "runs": [round(t, 3) for t in ts]}


@F.udf(returnType=StringType())
def distance_band(d):
    if d is None:
        return None
    return "court" if d < 2 else ("moyen" if d <= 5 else "long")


native = F.when(F.col("distance_km") < 2, "court").when(F.col("distance_km") <= 5, "moyen") \
          .when(F.col("distance_km").isNotNull(), "long")

res = {
    "rdd_ca_par_ville": bench(lambda: lines.map(json.loads).filter(lambda o: o["status"] == "DELIVERED")
                              .map(lambda o: (o["city"], o["amount_mad"])).reduceByKey(lambda a, b: a + b).collect()),
    "dataframe_ca_par_ville": bench(lambda: df.filter("status = 'DELIVERED'").groupBy("city")
                                    .agg(F.sum("amount_mad")).collect()),
    "sql_ca_par_ville": bench(lambda: spark.sql("SELECT city, SUM(amount_mad) FROM orders "
                                                "WHERE status='DELIVERED' GROUP BY city").collect()),
    "udf_python_400k": bench(lambda: big.withColumn("b", distance_band("distance_km")).groupBy("b").count().collect()),
    "when_otherwise_400k": bench(lambda: big.withColumn("b", native).groupBy("b").count().collect()),
}
banner("Mesures (mediane de 5 executions, donnees en cache)")
for k, v in res.items():
    print(f"{k:26s} {v['median_s']:7.3f} s   {v['runs']}")
save_json("part3_bench.json", res)
spark.stop()
