#!/usr/bin/env python3
"""Partie 5 : flux Kafka nettoyé, Silver Parquet et KPI Gold Delta Lake."""
import argparse
import json
import os
import time

from pyspark.sql import functions as F, types as T

from partie4_streaming import ORDERS_SCHEMA, create_spark, parse_orders, read_orders


RESTAURANTS_SCHEMA = T.StructType([
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
])

SILVER_SCHEMA = T.StructType([
    T.StructField(field.name, T.TimestampType() if field.name == "event_time" else field.dataType)
    for field in ORDERS_SCHEMA.fields
] + [T.StructField("restaurant_name", T.StringType()), T.StructField("category", T.StringType()),
     T.StructField("distance_band", T.StringType()), T.StructField("date", T.DateType())])


def clean_orders(raw, restaurants):
    orders = parse_orders(raw).filter(
        F.col("order_id").isNotNull() & F.col("event_time").isNotNull()
        & F.col("city").isNotNull() & F.col("restaurant_id").isNotNull()
        & F.col("courier_id").isNotNull()
        & F.col("status").isin("CREATED", "PICKED_UP", "DELIVERED", "CANCELLED")
        & (F.col("amount_mad") >= 0) & (F.col("distance_km") >= 0)
    )
    # Spark 3.5+ borne l'état de dédoublonnage sur la paire métier grâce au watermark.
    unique = (orders.withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["order_id", "status"]))
    reference = restaurants.select("restaurant_id", F.col("name").alias("restaurant_name"), "category")
    return (unique.join(F.broadcast(reference), "restaurant_id", "left")
            .withColumn("distance_band", F.when(F.col("distance_km") < 2, "court")
                        .when(F.col("distance_km") <= 5, "moyen").otherwise("long"))
            .withColumn("date", F.to_date("event_time")))


def make_kpis(silver):
    timed = silver.withWatermark("event_time", "10 minutes")
    tumbling = (timed.groupBy(F.window("event_time", "10 minutes"), "city")
                .agg(F.count("*").alias("nb_commandes"),
                     F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad").cast("decimal(18,2)"))
                           .otherwise(F.lit(0))).alias("ca_mad"))
                .select("city", F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"), "nb_commandes", "ca_mad"))
    sliding = (timed.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
               .agg(F.count("*").alias("nb_commandes"),
                    F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulees"))
               .select("city", F.col("window.start").alias("window_start"),
                       F.col("window.end").alias("window_end"), "nb_commandes", "nb_annulees",
                       F.round(100.0 * F.col("nb_annulees") / F.col("nb_commandes"), 2).alias("taux_annulation_pct")))
    sessions = (timed.groupBy(F.session_window("event_time", "5 minutes"), "courier_id")
                .agg(F.count("*").alias("nb_evenements"), F.max("event_time").alias("derniere_activite"))
                .select("courier_id", F.col("session_window.start").alias("session_start"),
                        F.col("session_window.end").alias("session_end"), "nb_evenements", "derniere_activite")
                .withColumn("duree_session_secondes", F.col("session_end").cast("long") - F.col("session_start").cast("long"))
                .withColumn("duree_activite_secondes", F.col("derniere_activite").cast("long") - F.col("session_start").cast("long")))
    return tumbling, sliding, sessions


def streaming_writer(df, args, name):
    writer = (df.writeStream.queryName(name).outputMode("append")
              .option("checkpointLocation", f"{args.lake}/checkpoints/partie5/{name}"))
    return writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime=args.trigger)


def monitor(queries, args):
    seen = {}
    deadline = time.monotonic() + args.duration if args.duration else float("inf")
    while True:
        for query in queries:
            for progress in query.recentProgress:
                if progress["timestamp"] <= seen.get(query.name, ""):
                    continue
                seen[query.name] = progress["timestamp"]
                print(json.dumps({"query": query.name, "batchId": progress["batchId"],
                                  "numInputRows": progress["numInputRows"], "eventTime": progress.get("eventTime"),
                                  "stateOperators": progress.get("stateOperators", []),
                                  "sources": progress.get("sources", [])}), flush=True)
            if not query.isActive:
                query.awaitTermination()
                if not args.available_now:
                    raise RuntimeError(f"Requête interrompue : {query.name}")
        if args.available_now and all(not q.isActive for q in queries):
            return
        if time.monotonic() >= deadline:
            return
        time.sleep(1)


def start_silver(spark, args):
    reference = spark.read.schema(RESTAURANTS_SCHEMA).json(args.restaurants)
    raw = read_orders(spark, args.bootstrap_servers, args.topic, args.input_dir)
    return (streaming_writer(clean_orders(raw, reference), args, "orders_clean")
            .format("parquet").partitionBy("city", "date").start(f"{args.lake}/silver/orders_clean"))


def start_gold(spark, args):
    silver = (spark.readStream.schema(SILVER_SCHEMA).format("parquet")
              .load(f"{args.lake}/silver/orders_clean"))
    tumbling, sliding, sessions = make_kpis(silver)
    queries = []
    try:
        queries.append(streaming_writer(tumbling, args, "kpi_city_10min").format("delta")
                       .start(f"{args.lake}/gold/kpi_city_10min"))
        queries.append(streaming_writer(sliding, args, "kpi_cancellation_10min").format("parquet")
                       .start(f"{args.lake}/gold/kpi_cancellation_10min"))
        queries.append(streaming_writer(sessions, args, "courier_sessions").format("parquet")
                       .start(f"{args.lake}/gold/courier_sessions"))
        return queries
    except BaseException:
        for query in queries:
            query.stop()
        raise


def show_gold(spark, lake):
    delta_path = f"{lake}/gold/kpi_city_10min"
    spark.read.format("delta").load(delta_path).orderBy("window_start", "city").show(30, truncate=False)
    spark.sql(f"DESCRIBE HISTORY delta.`{delta_path}`").select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
    for path in ("kpi_cancellation_10min", "courier_sessions"):
        print(path, flush=True)
        spark.read.parquet(f"{lake}/gold/{path}").show(20, truncate=False)


def verify_silver(spark, args):
    silver = spark.read.parquet(f"{args.lake}/silver/orders_clean")
    keys = ["order_id", "status"]
    unique_silver = silver.select(*keys).distinct()
    silver_count = silver.count()
    distinct_count = unique_silver.count()
    result = {"silver_rows": silver_count, "silver_distinct_keys": distinct_count,
              "silver_duplicates": silver_count - distinct_count}
    if not args.input_dir:
        kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", args.bootstrap_servers)
                 .option("subscribe", args.topic).option("startingOffsets", "earliest")
                 .option("endingOffsets", "latest").load().select(F.col("value").cast("string")))
        raw = parse_orders(kafka)
        unique_raw = raw.select(*keys).distinct()
        result.update(kafka_rows=raw.count(), kafka_distinct_keys=unique_raw.count(),
                      keys_missing_from_silver=unique_raw.join(unique_silver, keys, "left_anti").count(),
                      keys_only_in_silver=unique_silver.join(unique_raw, keys, "left_anti").count())
    print("VERIFICATION_SILVER", json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER_URL", "local[2]"))
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9094")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--lake", default="s3a://lake")
    parser.add_argument("--minio-endpoint", default="http://127.0.0.1:9000")
    parser.add_argument("--restaurants", default="restaurants.json")
    parser.add_argument("--input-dir")
    parser.add_argument("--stage", choices=["silver", "gold", "all", "show"], default="all")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--available-now", action="store_true", help="Traiter les données disponibles puis arrêter proprement")
    parser.add_argument("--duration", type=int)
    args = parser.parse_args()
    args.lake = args.lake.rstrip("/")
    if args.duration is not None and (args.duration <= 0 or args.available_now):
        parser.error("--duration doit être positif et utilisé sans --available-now")
    spark = create_spark(args.master, args.lake, args.minio_endpoint, "Jalon2_Partie5_Pipeline", delta=True)
    queries = []
    try:
        if args.stage in ("silver", "all"):
            silver = start_silver(spark, args)
            queries.append(silver)
            if args.available_now:
                monitor([silver], args)
                queries.clear()
            elif args.stage == "all":
                # Attendre la première écriture pour créer la source Parquet des KPI.
                while silver.lastProgress is None:
                    if not silver.isActive:
                        silver.awaitTermination()
                        raise RuntimeError("Le flux Silver s'est arrêté")
                    time.sleep(1)
        if args.stage in ("gold", "all"):
            queries.extend(start_gold(spark, args))
        if queries:
            monitor(queries, args)
        if args.stage == "show":
            verify_silver(spark, args)
            show_gold(spark, args.lake)
    except KeyboardInterrupt:
        print("Arrêt demandé.", flush=True)
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
