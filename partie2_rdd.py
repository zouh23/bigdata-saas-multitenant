#!/usr/bin/env python3
"""
PARTIE 2 : Traitement batch avec SparkCore (RDD)
Manipulation de l'API bas niveau sur l'historique de commandes (orders_history.jsonl).
"""
import os
import json
import time
from pyspark.sql import SparkSession

# Configuration environnement Windows
if os.name == 'nt' and not os.environ.get("HADOOP_HOME"):
    if os.path.exists("C:\\hadoop"):
        os.environ["HADOOP_HOME"] = "C:\\hadoop"
        os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

def main():
    print("================================================================================")
    print("                PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD)                ")
    print("================================================================================")

    master_url = os.environ.get("SPARK_MASTER_URL", "local[*]")
    spark = SparkSession.builder \
        .master(master_url) \
        .appName("Projet_SaaS_Partie2_RDD") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    input_file = "lake/bronze/history/orders_history.jsonl"
    if not os.path.exists(input_file):
        input_file = "orders_history.jsonl"
    print(f"[*] Fichier d'entrée : {input_file}")

    t_start = time.time()

    # -------------------------------------------------------------------------
    # Étape 1 : Chargement en RDD et parsing JSON
    # Transformation (Lazy) : sc.textFile() et rdd.map()
    # -------------------------------------------------------------------------
    raw_rdd = sc.textFile(input_file)
    parsed_rdd = raw_rdd.map(lambda line: json.loads(line))
    
    total_raw_count = raw_rdd.count() # Action (Eager)
    print(f"[1] Nombre total de lignes lues dans le fichier brut : {total_raw_count}")

    # -------------------------------------------------------------------------
    # Étape 2 : Filtrer pour garder uniquement les commandes DELIVERED
    # Transformation (Lazy) : rdd.filter()
    # -------------------------------------------------------------------------
    delivered_rdd = parsed_rdd.filter(lambda order: order.get("status") == "DELIVERED")
    delivered_count = delivered_rdd.count() # Action (Eager)
    print(f"[2] Nombre de commandes livrées (status == 'DELIVERED') : {delivered_count}")

    # -------------------------------------------------------------------------
    # Étape 3 : Chiffre d'affaires total par ville (map + reduceByKey)
    # Transformation (Lazy) : map(), reduceByKey()
    # Action (Eager) : collect()
    # -------------------------------------------------------------------------
    city_amount_rdd = delivered_rdd.map(lambda order: (order["city"], float(order["amount_mad"])))
    city_total_ca_rdd = city_amount_rdd.reduceByKey(lambda a, b: a + b)
    city_total_ca = city_total_ca_rdd.collect()

    print("\n--------------------------------------------------------------------------------")
    print(" [3] CHIFFRE D'AFFAIRES TOTAL PAR VILLE (map + reduceByKey)")
    print("--------------------------------------------------------------------------------")
    print(f"{'Ville':<15} | {'Chiffre d Affaires Total (MAD)':>30}")
    print("-" * 50)
    for city, ca in sorted(city_total_ca, key=lambda x: -x[1]):
        print(f"{city:<15} | {ca:>28.2f} MAD")

    # -------------------------------------------------------------------------
    # Étape 4 : Panier moyen par ville en UN SEUL PASSAGE
    # Clé: ville, Valeur: (somme_montants, nombre_commandes)
    # Transformation : map(), reduceByKey(), mapValues()
    # Action : collect()
    # -------------------------------------------------------------------------
    city_stats_rdd = delivered_rdd.map(lambda order: (order["city"], (float(order["amount_mad"]), 1))) \
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])) \
        .mapValues(lambda stats: (round(stats[0], 2), stats[1], round(stats[0] / stats[1], 2)))
    
    city_stats = city_stats_rdd.collect()

    print("\n--------------------------------------------------------------------------------")
    print(" [4] PANIER MOYEN PAR VILLE EN UN SEUL PASSAGE (reduceByKey)")
    print("--------------------------------------------------------------------------------")
    print(f"{'Ville':<15} | {'CA Total (MAD)':>15} | {'Nb Commandes':>15} | {'Panier Moyen (MAD)':>20}")
    print("-" * 75)
    for city, (ca, count, avg) in sorted(city_stats, key=lambda x: -x[1][0]):
        print(f"{city:<15} | {ca:>13.2f} MAD | {count:>15} | {avg:>18.2f} MAD")

    # -------------------------------------------------------------------------
    # Étape 5 : Top 5 des restaurants par nombre de commandes livrées
    # Transformation : map(), reduceByKey()
    # Action : takeOrdered()
    # -------------------------------------------------------------------------
    restaurant_orders_rdd = delivered_rdd.map(lambda order: (order["restaurant_id"], 1)) \
        .reduceByKey(lambda a, b: a + b)
    
    top5_restaurants = restaurant_orders_rdd.takeOrdered(5, key=lambda x: -x[1])

    print("\n--------------------------------------------------------------------------------")
    print(" [5] TOP 5 DES RESTAURANTS PAR NOMBRE DE COMMANDES LIVRÉES (takeOrdered)")
    print("--------------------------------------------------------------------------------")
    print(f"{'Rang':<6} | {'ID Restaurant':<15} | {'Nombre de Commandes Livrées':>30}")
    print("-" * 60)
    for rank, (r_id, nb) in enumerate(top5_restaurants, 1):
        print(f"{rank:<6} | {r_id:<15} | {nb:>30}")

    # -------------------------------------------------------------------------
    # Étape 6 : Affichage du Lineage (toDebugString)
    # -------------------------------------------------------------------------
    print("\n--------------------------------------------------------------------------------")
    print(" [6] LINEAGE DU RDD (toDebugString)")
    print("--------------------------------------------------------------------------------")
    lineage_str = city_stats_rdd.toDebugString().decode("utf-8")
    print(lineage_str)

    print("\n--------------------------------------------------------------------------------")
    print(" CLASSIFICATION DES OPÉRATIONS (TRANSFORMATIONS VS ACTIONS)")
    print("--------------------------------------------------------------------------------")
    print("""
    1. TRANSFORMATIONS (Évaluation paresseuse / Lazy - Construisent le DAG de dépendances) :
       - sc.textFile()      : Crée un HadoopRDD à partir des blocs de stockage.
       - rdd.map()          : Projection élément par élément (parsing JSON, extraction de tuples). Dépendance étroite (Narrow).
       - rdd.filter()       : Filtrage des éléments selon un prédicat (status == 'DELIVERED'). Dépendance étroite (Narrow).
       - rdd.reduceByKey()  : Agrégation distribuée par clé avec pré-agrégation côté mapper (combiner). Dépendance large (Wide) nécessitant un Shuffle.
       - rdd.mapValues()    : Transformation appliquée uniquement sur la valeur sans changer la clé ni la partition. Dépendance étroite (Narrow).

    2. ACTIONS (Évaluation immédiate / Eager - Déclenchent l'exécution des jobs sur le cluster) :
       - rdd.count()        : Compte le nombre d'éléments dans le RDD.
       - rdd.collect()      : Rapatrie l'ensemble des partitions résultantes vers la mémoire du Driver.
       - rdd.takeOrdered(5) : Trie et retourne les 5 premiers éléments au Driver sans rapatrier tout le RDD.
    """)

    t_total = time.time() - t_start
    print(f"[*] Temps total d'exécution Partie 2 (RDD) : {t_total:.3f} secondes\n")

    spark.stop()

if __name__ == "__main__":
    main()
