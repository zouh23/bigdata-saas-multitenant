#!/usr/bin/env python3
"""
PARTIE 3 : Spark SQL et DataFrames
Refonte et enrichissement de l'analyse avec l'API structurée (Spark SQL / DataFrames).
Optimisation Catalyst, Explain(True), UDF vs Native, et écriture Parquet partitionnée.
"""
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
)
from pyspark.sql.functions import (
    col, sum as _sum, count as _count, round as _round, desc, udf, when
)

# Configuration environnement Windows
if os.name == 'nt' and not os.environ.get("HADOOP_HOME"):
    if os.path.exists("C:\\hadoop"):
        os.environ["HADOOP_HOME"] = "C:\\hadoop"
        os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

def main():
    print("================================================================================")
    print("                PARTIE 3 : SPARK SQL ET DATAFRAMES                             ")
    print("================================================================================")

    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    spark = SparkSession.builder \
        .master(master_url) \
        .appName("Projet_SaaS_Partie3_DataFrames") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    t_start = time.time()

    # -------------------------------------------------------------------------
    # Étape 1 : Lecture avec schéma explicite StructType (SANS INFÉRENCE)
    # -------------------------------------------------------------------------
    orders_schema = StructType([
        StructField("order_id", StringType(), False),
        StructField("restaurant_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("city", StringType(), False),
        StructField("status", StringType(), False),
        StructField("amount_mad", DoubleType(), False),
        StructField("items_count", IntegerType(), False),
        StructField("distance_km", DoubleType(), False),
        StructField("courier_id", StringType(), False),
        StructField("event_time", StringType(), False)
    ])

    restaurants_schema = StructType([
        StructField("restaurant_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("category", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False)
    ])

    orders_path = "lake/bronze/history/orders_history.jsonl"
    if not os.path.exists(orders_path):
        orders_path = "orders_history.jsonl"

    restaurants_path = "restaurants.json"

    print(f"[*] Chargement des DataFrames avec schémas stricts...")
    df_orders = spark.read.schema(orders_schema).json(orders_path)
    df_restaurants = spark.read.schema(restaurants_schema).json(restaurants_path)

    print(f"[OK] Orders count : {df_orders.count()} lignes")
    print(f"[OK] Restaurants count : {df_restaurants.count()} lignes")
    print("\nSchéma DataFrame Orders :")
    df_orders.printSchema()

    # -------------------------------------------------------------------------
    # Étape 2 : CA par ville avec API DataFrame, puis en SQL
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [2.1] CHIFFRE D'AFFAIRES PAR VILLE (API DATAFRAME)")
    print("--------------------------------------------------------------------------------")
    df_ca_city = df_orders.filter(col("status") == "DELIVERED") \
        .groupBy("city") \
        .agg(
            _round(_sum("amount_mad"), 2).alias("ca_total_mad"),
            _count("order_id").alias("nb_commandes"),
            _round(_sum("amount_mad") / _count("order_id"), 2).alias("panier_moyen_mad")
        ) \
        .orderBy(desc("ca_total_mad"))
    
    df_ca_city.show(truncate=False)

    print("\n--------------------------------------------------------------------------------")
    print(" [2.2] CHIFFRE D'AFFAIRES PAR VILLE (SPARK SQL)")
    print("--------------------------------------------------------------------------------")
    df_orders.createOrReplaceTempView("orders")
    df_restaurants.createOrReplaceTempView("restaurants")

    sql_query = """
        SELECT 
            city,
            ROUND(SUM(amount_mad), 2) AS ca_total_mad,
            COUNT(order_id) AS nb_commandes,
            ROUND(SUM(amount_mad) / COUNT(order_id), 2) AS panier_moyen_mad
        FROM orders
        WHERE status = 'DELIVERED'
        GROUP BY city
        ORDER BY ca_total_mad DESC
    """
    df_ca_sql = spark.sql(sql_query)
    df_ca_sql.show(truncate=False)

    # -------------------------------------------------------------------------
    # Étape 3 : Jointure commandes - restaurants et CA par catégorie et par ville
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [3] JOINTURE ET CHIFFRE D'AFFAIRES PAR CATÉGORIE ET PAR VILLE")
    print("--------------------------------------------------------------------------------")
    # Pour éviter l'ambiguïté de la colonne 'city', nous qualifions ou renommons
    df_joined = df_orders.filter(col("status") == "DELIVERED") \
        .join(df_restaurants.select("restaurant_id", "category", col("name").alias("resto_name")), on="restaurant_id", how="inner")

    df_cat_city_ca = df_joined.groupBy("category", "city") \
        .agg(
            _round(_sum("amount_mad"), 2).alias("ca_total_mad"),
            _count("order_id").alias("nb_commandes")
        ) \
        .orderBy(desc("ca_total_mad"))

    df_cat_city_ca.show(15, truncate=False)

    # -------------------------------------------------------------------------
    # Étape 4 : UDF distance_band VS Version Native (when / otherwise)
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [4] COMPARAISON DE PERFORMANCE : UDF PYTHON VS EXPRESSION NATIVE CATALYST")
    print("--------------------------------------------------------------------------------")
    
    # 1. Définition de l'UDF Python
    def py_distance_band(dist):
        if dist is None:
            return "inconnu"
        if dist < 2.0:
            return "court"
        elif 2.0 <= dist <= 5.0:
            return "moyen"
        else:
            return "long"

    spark_udf_distance_band = udf(py_distance_band, StringType())

    # Benchmark Version UDF
    t0_udf = time.time()
    df_with_udf = df_orders.withColumn("distance_band", spark_udf_distance_band(col("distance_km")))
    count_udf = df_with_udf.groupBy("distance_band").count().collect()
    t_udf = time.time() - t0_udf

    # Benchmark Version Native (when/otherwise)
    t0_native = time.time()
    df_with_native = df_orders.withColumn(
        "distance_band",
        when(col("distance_km") < 2.0, "court")
        .when((col("distance_km") >= 2.0) & (col("distance_km") <= 5.0), "moyen")
        .otherwise("long")
    )
    count_native = df_with_native.groupBy("distance_band").count().collect()
    t_native = time.time() - t0_native

    print(f"  • Temps d'exécution avec UDF Python      : {t_udf:.4f} s")
    print(f"  • Temps d'exécution sans UDF (when/native): {t_native:.4f} s")
    speedup = (t_udf / t_native) if t_native > 0 else 1.0
    print(f"  • Facteur d'accélération (Speedup)       : {speedup:.2f}x plus rapide sans UDF !\n")
    print("Répartition des tranches de distance (Version Native) :")
    for row in count_native:
        print(f"    - {row['distance_band']} : {row['count']} commandes")

    # -------------------------------------------------------------------------
    # Étape 5 : Écriture en Parquet dans lake/silver/orders_history/ partitionné par city
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [5] ÉCRITURE EN PARQUET DANS LAKE/SILVER/ORDERS_HISTORY/ (PARTITION PAR VILLE)")
    print("--------------------------------------------------------------------------------")
    silver_output_path = "lake/silver/orders_history"
    
    # Nettoyage et enrichissement : ajout de distance_band native et jointure restaurant
    df_silver_clean = df_orders.filter(col("status").isNotNull()) \
        .withColumn(
            "distance_band",
            when(col("distance_km") < 2.0, "court")
            .when((col("distance_km") >= 2.0) & (col("distance_km") <= 5.0), "moyen")
            .otherwise("long")
        ) \
        .join(df_restaurants.select("restaurant_id", "category", col("name").alias("restaurant_name")), on="restaurant_id", how="left")

    df_silver_clean.write \
        .mode("overwrite") \
        .partitionBy("city") \
        .parquet(silver_output_path)

    print(f"[OK] Données écrites avec succès en Parquet dans : {silver_output_path}")
    if os.path.exists(silver_output_path):
        partitions = [d for d in os.listdir(silver_output_path) if d.startswith("city=")]
        print(f"     Partitions créées ({len(partitions)}) : {', '.join(partitions)}")

    # -------------------------------------------------------------------------
    # Étape 6 : EXPLAIN(True) sur la jointure (Analyse complète des plans)
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [6] SORTIE DE EXPLAIN(TRUE) SUR LA REQUÊTE DE JOINTURE")
    print("--------------------------------------------------------------------------------")
    join_query = df_orders.filter(col("status") == "DELIVERED") \
        .join(df_restaurants, on="restaurant_id", how="inner")
    
    join_query.explain(True)

    # -------------------------------------------------------------------------
    # Étape 7 : Mesure de performance globale
    # -------------------------------------------------------------------------
    t_total = time.time() - t_start
    print(f"\n[*] Temps total d'exécution Partie 3 (DataFrames) : {t_total:.3f} secondes\n")

    spark.stop()

if __name__ == "__main__":
    main()
