"""Elements partages par tous les scripts PySpark du projet FastFood.ma."""
import json
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

LAKE = "s3a://lake"
BRONZE_HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"
BRONZE_RAW = f"{LAKE}/bronze/orders_raw"
BRONZE_REF = f"{LAKE}/bronze/referentiel/restaurants.json"
SILVER_HISTORY = f"{LAKE}/silver/orders_history"
SILVER_CLEAN = f"{LAKE}/silver/orders_clean"
GOLD_KPI = f"{LAKE}/gold/kpi_city_10min"
GOLD_CANCEL = f"{LAKE}/gold/cancel_rate_sliding"
GOLD_SESSIONS = f"{LAKE}/gold/courier_sessions"
GOLD_GRAPH = f"{LAKE}/gold/graph_analysis"
CHECKPOINTS = f"{LAKE}/checkpoints"

PROJECT = "/opt/project"
RESTAURANTS_LOCAL = f"{PROJECT}/data/restaurants.json"
OUTPUTS = f"{PROJECT}/outputs"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

# Schema explicite des evenements (aucune inference)
ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def get_spark(app_name: str, cores: int | None = None, extra: dict | None = None) -> SparkSession:
    b = SparkSession.builder.appName(app_name)
    if cores:
        b = b.config("spark.cores.max", str(cores))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


@contextmanager
def timer(label: str, store: dict):
    t0 = time.perf_counter()
    yield
    store[label] = round(time.perf_counter() - t0, 3)
    print(f"[TIMER] {label}: {store[label]} s")


def save_json(name: str, obj):
    os.makedirs(OUTPUTS, exist_ok=True)
    with open(f"{OUTPUTS}/{name}", "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=str)


def banner(title: str):
    print("\n" + "=" * 78 + f"\n{title}\n" + "=" * 78)
