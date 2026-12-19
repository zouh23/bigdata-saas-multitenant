#!/usr/bin/env python3
"""
PARTIE 1 : Mise en place du cluster et positionnement
Lancement d'une SparkSession connectée au Master et affichage des métadonnées requises.
"""
import os
import sys
import argparse
from pyspark.sql import SparkSession

# Configuration HADOOP_HOME pour Windows
if os.name == 'nt' and not os.environ.get("HADOOP_HOME"):
    if os.path.exists("C:\\hadoop"):
        os.environ["HADOOP_HOME"] = "C:\\hadoop"
        os.environ["PATH"] = "C:\\hadoop\\bin;" + os.environ.get("PATH", "")

def init_spark(master_url="local[*]"):
    app_name = "Projet_SaaS_MultiTenant_Partie1"

    print("================================================================================")
    print("                PARTIE 1 : INITIALISATION DE LA SPARK SESSION                  ")
    print("================================================================================")
    print(f"[*] Initialisation de la SparkSession connectée à : {master_url}")
    print(f"[*] Nom de l'application : {app_name}")

    spark = SparkSession.builder \
        .master(master_url) \
        .appName(app_name) \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # 3.1.2 - Étape 3 : Afficher :
    # - la version de Spark
    # - le master
    # - l'appName
    # - le nombre de cœurs disponibles (sc.defaultParallelism)
    version = spark.version
    master = sc.master
    app = sc.appName
    parallelism = sc.defaultParallelism

    print("\n" + "=" * 80)
    print("                      INFORMATIONS DU CLUSTER SPARK                            ")
    print("=" * 80)
    print(f"  • Version de Apache Spark       : {version}")
    print(f"  • Spark Master URL              : {master}")
    print(f"  • Nom de l'application (appName): {app}")
    print(f"  • Cœurs disponibles / parallélisme: {parallelism} (sc.defaultParallelism)")
    print("=" * 80 + "\n")

    return spark

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Partie 1: Spark Cluster Initialization")
    parser.add_argument("--master", type=str, default="local[*]", help="Master URL (ex: spark://spark-master:7077 ou local[*])")
    args = parser.parse_args()

    spark = init_spark(master_url=args.master)
    spark.stop()
    print("[OK] SparkSession fermée avec succès.")
