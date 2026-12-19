import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Analyse GraphX des mêmes sommets et arêtes validés par GraphFrames. */
object Partie6GraphX {
  def main(args: Array[String]): Unit = {
    val lake = args.headOption.getOrElse("s3a://lake").stripSuffix("/")
    val endpoint = args.lift(1).getOrElse("http://127.0.0.1:9000")
    val builder = SparkSession.builder()
      .appName("Jalon2_Partie6_GraphX")
      .config("spark.sql.shuffle.partitions", "4")
    if (lake.startsWith("s3a://")) {
      builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", sys.env.getOrElse("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", sys.env.getOrElse("MINIO_ROOT_PASSWORD", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    }
    val spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    try {
      val vertices = spark.read.parquet(s"$lake/silver/graph_vertices")
      val edges = spark.read.parquet(s"$lake/silver/graph_edges")
      val tenants = vertices.select("tenant_id").distinct().as[String].collect().sorted
      val gold = s"$lake/gold/graph_analysis"
      val started = System.nanoTime()

      val metricsByTenant = tenants.map { tenant =>
        val tenantStart = System.nanoTime()
        val tenantVertices = vertices.filter(col("tenant_id") === tenant)
        val tenantEdges = edges.filter(col("tenant_id") === tenant)
        val verticesRDD = tenantVertices.select("vertex_id", "id", "type").rdd.map { row =>
          (row.getLong(0): VertexId, (row.getString(1), row.getString(2)))
        }
        val edgesRDD = tenantEdges.select("src_id", "dst_id", "relationship").rdd.map { row =>
          Edge(row.getLong(0), row.getLong(1), row.getString(2))
        }
        val graph = Graph(verticesRDD, edgesRDD, ("unknown", "unknown")).cache()
        val degree = graph.degrees.toDF("vertex_id", "degree")
        val inDegree = graph.inDegrees.toDF("vertex_id", "inDegree")
        val outDegree = graph.outDegrees.toDF("vertex_id", "outDegree")
        val components = graph.connectedComponents().vertices.toDF("vertex_id", "component_id")
        val ranks = graph.pageRank(0.001).vertices.toDF("vertex_id", "page_rank")
        val metrics = tenantVertices.join(degree, Seq("vertex_id"), "left")
          .join(inDegree, Seq("vertex_id"), "left")
          .join(outDegree, Seq("vertex_id"), "left")
          .join(components, Seq("vertex_id"))
          .join(ranks, Seq("vertex_id"))
          .na.fill(0, Seq("degree", "inDegree", "outDegree"))
          .cache()
        val vertexCount = metrics.count()
        val edgeCount = tenantEdges.count()
        val componentCount = metrics.select("component_id").distinct().count()
        val seconds = (System.nanoTime() - tenantStart) / 1e9
        println(f"TENANT $tenant : $vertexCount sommets, $edgeCount arêtes, $componentCount composantes, $seconds%.3f s")
        metrics.orderBy(desc("page_rank"), asc("id")).select("id", "degree", "component_id", "page_rank").show(5, truncate = false)
        graph.unpersist()
        metrics
      }
      val metrics = metricsByTenant.reduce(_.unionByName(_))
      metrics.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$gold/graphx_metrics")

      val graphframes = spark.read.parquet(s"$gold/graphframes_degrees")
        .select(col("tenant_id"), col("id"), col("degree").alias("gf_degree"),
          col("inDegree").alias("gf_in"), col("outDegree").alias("gf_out"))
      val comparison = metrics.select("tenant_id", "id", "degree", "inDegree", "outDegree")
        .join(graphframes, Seq("tenant_id", "id"), "full_outer")
        .withColumn("match_degrees", col("degree").eqNullSafe(col("gf_degree")) &&
          col("inDegree").eqNullSafe(col("gf_in")) && col("outDegree").eqNullSafe(col("gf_out")))
      val mismatches = comparison.filter(!col("match_degrees")).count()
      val compared = comparison.count()
      comparison.groupBy("tenant_id").agg(count(lit(1)).alias("vertices"),
        sum(when(col("match_degrees"), 0).otherwise(1)).alias("mismatches")).show(truncate = false)
      comparison.write.mode("overwrite").partitionBy("tenant_id").parquet(s"$gold/comparison_degrees")
      println(s"COMPARISON: $compared vertices, $mismatches mismatches")
      require(mismatches == 0 && compared == vertices.count(), "GraphX et GraphFrames divergent")
      println(f"Temps GraphX (analyses et exports) : ${(System.nanoTime() - started) / 1e9}%.3f s")
      metricsByTenant.foreach(_.unpersist())
    } finally {
      spark.stop()
    }
  }
}
