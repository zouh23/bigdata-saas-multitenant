#!/usr/bin/env python3
"""Partie 4 : Kafka, Structured Streaming et ingestion Bronze."""
import argparse
import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


ORDERS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("amount_mad", T.DoubleType()),
    T.StructField("items_count", T.IntegerType()),
    T.StructField("distance_km", T.DoubleType()),
    T.StructField("courier_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
])


def create_spark(master, lake, minio_endpoint, app_name="Jalon2_Partie4_Streaming", delta=False):
    if os.name == "nt" and Path(r"C:\hadoop\bin\winutils.exe").exists():
        os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
        os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

    builder = (SparkSession.builder.master(master)
               .appName(app_name)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4"))
    if lake.startswith("s3a://"):
        builder = (builder
                   .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
                   .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
                   .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
                   .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"))
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                   .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))
    if delta:
        builder = (builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_orders(spark, bootstrap_servers, topic, input_dir=None):
    if input_dir:
        # Source de test reproductible : un fichier de messages JSONL par lot.
        return spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(input_dir)
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load().select(F.col("value").cast("string").alias("value")))


def parse_orders(raw):
    return (raw.select(F.from_json("value", ORDERS_SCHEMA).alias("order"))
            .select("order.*")
            .withColumn("event_time", F.try_to_timestamp("event_time")))


def start_queries(raw, lake, trigger):
    lake = lake.rstrip("/")
    orders = parse_orders(raw)
    valid = orders.filter(F.col("order_id").isNotNull() & F.col("event_time").isNotNull())
    queries = []

    def writer(df, name, mode):
        return (df.writeStream.queryName(name).outputMode(mode)
                .option("checkpointLocation", f"{lake}/checkpoints/partie4/{name}")
                .trigger(processingTime=trigger))

    try:
        queries.append(writer(orders, "orders_console", "append")
                       .format("console").option("truncate", "false").option("numRows", 10).start())

        # Le sink text conserve le message JSON original, une ligne par événement.
        queries.append(writer(raw, "orders_bronze", "append")
                       .format("text").start(f"{lake}/bronze/orders_raw"))

        counts = valid.groupBy("city", "status").count()
        queries.append(writer(counts, "counts_city_status", "complete")
                       .format("console").option("truncate", "false").option("numRows", 100).start())

        # Le mode complete conserve tout son état. Une agrégation fenêtrée
        # séparée en update permet de constater les rejets dus au watermark.
        windows = (valid.withWatermark("event_time", "10 minutes")
                   .groupBy(F.window("event_time", "10 minutes"), "city", "status").count())
        queries.append(writer(windows, "watermark_windows", "update")
                       .format("console").option("truncate", "false").option("numRows", 30).start())
        return queries
    except BaseException:
        for query in queries:
            query.stop()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER_URL", "local[*]"))
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9094")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--lake", default="lake")
    parser.add_argument("--minio-endpoint", default="http://localhost:9000")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--duration", type=int, help="Durée de démonstration en secondes")
    parser.add_argument("--input-dir", help="Source locale JSONL pour les tests")
    args = parser.parse_args()
    if args.duration is not None and args.duration <= 0:
        parser.error("--duration doit être strictement positif")

    spark = create_spark(args.master, args.lake, args.minio_endpoint)
    queries = []
    try:
        raw = read_orders(spark, args.bootstrap_servers, args.topic, args.input_dir)
        queries = start_queries(raw, args.lake, args.trigger)
        print("Requêtes démarrées :", ", ".join(q.name for q in queries), flush=True)
        last_timestamp = {}
        deadline = time.monotonic() + args.duration if args.duration else float("inf")
        while time.monotonic() < deadline:
            for query in queries:
                if not query.isActive:
                    query.awaitTermination()
                    raise RuntimeError(f"Requête arrêtée : {query.name}")
                for progress in query.recentProgress:
                    if progress["timestamp"] <= last_timestamp.get(query.name, ""):
                        continue
                    last_timestamp[query.name] = progress["timestamp"]
                    print(json.dumps({
                        "query": query.name,
                        "batchId": progress["batchId"],
                        "numInputRows": progress["numInputRows"],
                        "eventTime": progress.get("eventTime", {}),
                        "droppedByWatermark": sum(s.get("numRowsDroppedByWatermark", 0)
                                                  for s in progress.get("stateOperators", [])),
                        "sources": progress.get("sources", []),
                    }), flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        print("Arrêt demandé.", flush=True)
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
