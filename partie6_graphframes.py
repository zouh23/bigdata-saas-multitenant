#!/usr/bin/env python3
"""Partie 6 : génération multi-tenant, GraphFrames, motifs et anomalies."""
import argparse
import os
import random
import time
from pathlib import Path

from graphframes import GraphFrame
from pyspark.sql import functions as F

from partie4_streaming import create_spark


VERTEX_SCHEMA = "id string, vertex_id long, tenant_id string, type string, label string"
EDGE_SCHEMA = "src string, dst string, relationship string, authorised boolean"


def generate_graph():
    rng = random.Random(42)
    vertices, edges = [], []
    for tenant_index, tenant in enumerate(("tenant_a", "tenant_b", "tenant_c"), 1):
        for kind, count, offset in (("user", 20, 0), ("role", 6, 100), ("resource", 12, 200)):
            for index in range(count):
                vertices.append((f"{tenant}:{kind}:{index:02}", tenant_index * 1000 + offset + index,
                                 tenant, kind, f"{kind}_{index:02}"))
        for index in range(20):
            roles = rng.sample(range(6), 2 if index % 4 == 0 else 1)
            if tenant == "tenant_a" and index == 0:
                roles = list(range(5))
            for role in roles:
                edges.append((f"{tenant}:user:{index:02}", f"{tenant}:role:{role:02}", "HAS_ROLE", True))
        for role in range(6):
            resources = rng.sample(range(11), 3)
            if tenant == "tenant_b":
                resources = sorted(set(resources + [0]))
            for resource in resources:
                edges.append((f"{tenant}:role:{role:02}", f"{tenant}:resource:{resource:02}", "CAN_ACCESS", True))
    # Une tentative inter-tenant volontaire permet de vérifier que la règle la rejette.
    edges.append(("tenant_a:user:01", "tenant_b:role:00", "HAS_ROLE", False))
    return vertices, edges


def write_partitioned(df, path):
    df.write.mode("overwrite").partitionBy("tenant_id").parquet(path)


def visualize(vertices, edges, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    owner = "tenant_a:user:00"
    roles = sorted(dst for src, dst, rel, allowed in edges if src == owner and rel == "HAS_ROLE" and allowed)
    resources = sorted({dst for src, dst, rel, allowed in edges if src in roles and rel == "CAN_ACCESS" and allowed})
    positions = {owner: (0, 0.5)}
    for column, nodes in ((1, roles), (2, resources)):
        positions.update({node: (column, (i + 1) / (len(nodes) + 1)) for i, node in enumerate(nodes)})
    fig, ax = plt.subplots(figsize=(11, 7))
    labels = {v[0]: v[4] for v in vertices}
    for src, dst, rel, allowed in edges:
        if allowed and src in positions and dst in positions:
            xs, ys = positions[src], positions[dst]
            ax.annotate("", xy=ys, xytext=xs, arrowprops={"arrowstyle": "->", "color": "#91a3b0", "lw": 0.9})
    for nodes, color in (([owner], "#b64c4c"), (roles, "#4979a9"), (resources, "#27836c")):
        for node in nodes:
            x, y = positions[node]
            ax.scatter(x, y, s=180, color=color, zorder=3)
            ax.text(x + 0.06, y, labels[node], va="center", fontsize=9)
    ax.set(xlim=(-0.15, 2.45), ylim=(-0.04, 1.04), title="Tenant A – utilisateur à privilèges élevés")
    ax.axis("off")
    fig.tight_layout()
    Path(output).parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=160, bbox_inches="tight")
    plt.close(fig)


def analyse(spark, lake, output):
    generated_vertices, generated_edges = generate_graph()
    vertices = spark.createDataFrame(generated_vertices, VERTEX_SCHEMA).cache()
    edges = spark.createDataFrame(generated_edges, EDGE_SCHEMA).cache()
    vertices.write.mode("overwrite").partitionBy("tenant_id").parquet(f"{lake}/bronze/graph_vertices")
    edges.write.mode("overwrite").parquet(f"{lake}/bronze/graph_edges")

    # Relier chaque extrémité au référentiel, contrôler types, autorisation et tenant.
    src = vertices.select(F.col("id").alias("src"), F.col("tenant_id").alias("src_tenant"),
                          F.col("vertex_id").alias("src_id"), F.col("type").alias("src_type"))
    dst = vertices.select(F.col("id").alias("dst"), F.col("tenant_id").alias("dst_tenant"),
                          F.col("vertex_id").alias("dst_id"), F.col("type").alias("dst_type"))
    audited = edges.join(src, "src").join(dst, "dst").cache()
    invalid = audited.filter((F.col("src_tenant") != F.col("dst_tenant")) | ~F.col("authorised"))
    clean = (audited.filter((F.col("src_tenant") == F.col("dst_tenant")) & F.col("authorised")
                            & (((F.col("relationship") == "HAS_ROLE") & (F.col("src_type") == "user") & (F.col("dst_type") == "role"))
                               | ((F.col("relationship") == "CAN_ACCESS") & (F.col("src_type") == "role") & (F.col("dst_type") == "resource"))))
             .select("src", "dst", "src_id", "dst_id", "relationship", F.col("src_tenant").alias("tenant_id")).cache())
    assert vertices.count() == vertices.select("id").distinct().count() == vertices.select("vertex_id").distinct().count()
    assert audited.count() == edges.count(), "Une arête référence un sommet absent"
    print("Relations inter-tenant rejetées :", invalid.count(), flush=True)
    invalid.select("src", "dst", "src_tenant", "dst_tenant", "relationship", "authorised").show(truncate=False)
    write_partitioned(vertices, f"{lake}/silver/graph_vertices")
    write_partitioned(clean, f"{lake}/silver/graph_edges")

    start = time.perf_counter()
    graph = GraphFrame(vertices, clean)
    motifs = (graph.find("(u)-[ur]->(r); (r)-[rr]->(s)")
              .filter((F.col("ur.relationship") == "HAS_ROLE") & (F.col("rr.relationship") == "CAN_ACCESS"))
              .select(F.col("u.tenant_id").alias("tenant_id"), F.col("u.id").alias("user_id"),
                      F.col("r.id").alias("role_id"), F.col("s.id").alias("resource_id")).cache())
    degree = (vertices.join(graph.inDegrees, "id", "left").join(graph.outDegrees, "id", "left")
              .fillna(0, subset=["inDegree", "outDegree"])
              .withColumn("degree", F.col("inDegree") + F.col("outDegree")).cache())
    summary = (vertices.groupBy("tenant_id").agg(F.count("*").alias("vertices"))
               .join(clean.groupBy("tenant_id").agg(F.count("*").alias("edges")), "tenant_id")
               .join(motifs.groupBy("tenant_id").agg(F.count("*").alias("motifs")), "tenant_id"))
    summary.show(truncate=False)
    motifs.show(10, truncate=False)
    degree.orderBy(F.desc("degree"), "id").show(10, truncate=False)
    users_alert = (degree.filter((F.col("type") == "user") & (F.col("outDegree") >= 4))
                   .select("tenant_id", F.col("id").alias("entity_id"), F.lit("roles_excessifs").alias("rule"),
                           F.col("outDegree").cast("long").alias("value"), F.lit(4).alias("threshold"),
                           F.lit("Utilisateur possédant au moins 4 rôles").alias("reason")))
    resource_alert = (degree.filter((F.col("type") == "resource") & (F.col("inDegree") >= 4))
                      .select("tenant_id", F.col("id").alias("entity_id"), F.lit("ressource_tres_accessible").alias("rule"),
                              F.col("inDegree").cast("long").alias("value"), F.lit(4).alias("threshold"),
                              F.lit("Ressource accessible via au moins 4 rôles").alias("reason")))
    access_alert = (motifs.groupBy("tenant_id", "user_id").agg(F.countDistinct("resource_id").alias("value"))
                    .filter(F.col("value") >= 9)
                    .select("tenant_id", F.col("user_id").alias("entity_id"), F.lit("concentration_acces").alias("rule"),
                            "value", F.lit(9).alias("threshold"), F.lit("Au moins 9 ressources accessibles").alias("reason")))
    isolation_alert = (invalid.select(F.col("src_tenant").alias("tenant_id"),
                        F.concat_ws(" -> ", "src", "dst").alias("entity_id"), F.lit("relation_inter_tenant").alias("rule"),
                        F.lit(1).cast("long").alias("value"), F.lit(1).alias("threshold"),
                        F.lit("Relation non autorisée exclue du graphe analytique").alias("reason")))
    alerts = users_alert.unionByName(resource_alert).unionByName(access_alert).unionByName(isolation_alert).cache()
    alerts.show(truncate=False)
    gold = f"{lake}/gold/graph_analysis"
    for df, name in ((degree, "graphframes_degrees"), (motifs, "motifs"), (summary, "tenant_summary"), (alerts, "anomalies")):
        write_partitioned(df, f"{gold}/{name}")
    print(f"Temps GraphFrames (analyses et exports) : {time.perf_counter() - start:.3f} s", flush=True)
    visualize(generated_vertices, generated_edges, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER_URL", "local[2]"))
    parser.add_argument("--lake", default="s3a://lake")
    parser.add_argument("--minio-endpoint", default="http://127.0.0.1:9000")
    parser.add_argument("--visualization", default="preuves/graphe_tenant_a.png")
    args = parser.parse_args()
    spark = create_spark(args.master, args.lake, args.minio_endpoint, "Jalon2_Partie6_GraphFrames")
    try:
        analyse(spark, args.lake.rstrip("/"), args.visualization)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
