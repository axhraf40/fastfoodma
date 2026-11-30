// Partie 6 - GraphX (Scala / RDD) sur les memes donnees Parquet que GraphFrames.
//
// Execution (dans le conteneur jupyter) :
//   spark-shell --master spark://spark-master:7077 -i /opt/project/graphx/GraphXAnalysis.scala
// ou compilation avec sbt (voir graphx/build.sbt) puis spark-submit --class GraphXAnalysis.

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object GraphXAnalysis {
  val GOLD = "s3a://lake/gold/graph_analysis"

  def time[T](label: String, timings: scala.collection.mutable.LinkedHashMap[String, Double])(f: => T): T = {
    val t0 = System.nanoTime(); val r = f
    timings(label) = (System.nanoTime() - t0) / 1e9
    println(f"[TIMER] $label: ${timings(label)}%.3f s"); r
  }

  /** Construit un Graph GraphX a partir de DataFrames (id String) en attribuant des VertexId Long uniques. */
  def buildGraph(spark: SparkSession, vDf: DataFrame, eDf: DataFrame)
      : (Graph[(String, String, String), String], DataFrame) = {
    import spark.implicits._
    // zipWithUniqueId : identifiant Long unique, sans collision (contrairement a un hash)
    val idMap: DataFrame = vDf.select("id", "type", "city").rdd
      .zipWithUniqueId()
      .map { case (r, vid) => (r.getString(0), vid, r.getString(1), Option(r.getString(2)).getOrElse("")) }
      .toDF("id", "vid", "type", "city").cache()
    val vertices: RDD[(VertexId, (String, String, String))] =
      idMap.rdd.map(r => (r.getLong(1), (r.getString(0), r.getString(2), r.getString(3))))
    val edges: RDD[Edge[String]] = eDf
      .join(idMap.select($"id".as("src"), $"vid".as("srcId")), "src")
      .join(idMap.select($"id".as("dst"), $"vid".as("dstId")), "dst")
      .select("srcId", "dstId", "relationship").rdd
      .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2)))
    (Graph(vertices, edges).cache(), idMap)
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")
    val timings = scala.collection.mutable.LinkedHashMap[String, Double]()

    // ---------------------------------------------------------------- graphe complet
    val vDf = spark.read.parquet(s"$GOLD/vertices")
    val eDf = spark.read.parquet(s"$GOLD/edges")
    val (graph, idMap) = time("graphx_build_graph", timings) {
      val r = buildGraph(spark, vDf, eDf); r._1.vertices.count(); r._1.edges.count(); r
    }
    println(s"Sommets : ${graph.numVertices}  Aretes : ${graph.numEdges}")

    // degres (in/out/total)
    val degDf = time("graphx_degrees_full", timings) {
      val d = graph.degrees.leftOuterJoin(graph.inDegrees).leftOuterJoin(graph.outDegrees)
        .map { case (vid, ((deg, in), out)) => (vid, deg, in.getOrElse(0), out.getOrElse(0)) }
        .toDF("vid", "degree", "inDegree", "outDegree")
        .join(idMap, "vid").cache()
      d.count(); d
    }
    println("Top 5 sommets par degre (GraphX) :")
    degDf.orderBy(desc("degree")).show(5, false)

    // composantes connexes : identifiant de composante = plus petit VertexId de la composante
    val ccDf = time("graphx_connected_components", timings) {
      val cc = graph.connectedComponents().vertices.toDF("vid", "component").join(idMap, "vid").cache()
      cc.count(); cc
    }
    val compSizes = ccDf.groupBy("component").count().orderBy(desc("count"))
    println(s"Nombre de composantes connexes : ${compSizes.count()}")
    compSizes.show(5, false)

    // PageRank (tolerance 0.001) : sommets structurants du reseau
    val prDf = time("graphx_pagerank", timings) {
      val pr = graph.pageRank(0.001).vertices.toDF("vid", "pagerank").join(idMap, "vid").cache()
      pr.count(); pr
    }
    println("Top 10 PageRank :")
    prDf.orderBy(desc("pagerank")).show(10, false)
    println("Top 5 PageRank par type :")
    prDf.withColumn("rk", row_number().over(
        org.apache.spark.sql.expressions.Window.partitionBy("type").orderBy(desc("pagerank"))))
      .filter($"rk" <= 5).orderBy($"type", $"rk").show(20, false)

    // ---------------------------------------------------------------- sous-ensemble identique (Rabat)
    val (sub, subMap) = buildGraph(spark, spark.read.parquet(s"$GOLD/subset_vertices"),
                                   spark.read.parquet(s"$GOLD/subset_edges"))
    sub.edges.count()
    time("graphx_degrees_subset_rabat", timings) {
      sub.degrees.leftOuterJoin(sub.inDegrees).leftOuterJoin(sub.outDegrees)
        .map { case (vid, ((deg, in), out)) => (vid, deg, in.getOrElse(0), out.getOrElse(0)) }
        .toDF("vid", "degree", "inDegree", "outDegree").join(subMap.select("vid", "id"), "vid")
        .select("id", "degree", "inDegree", "outDegree")
        .write.mode("overwrite").parquet(s"$GOLD/degrees_subset_graphx")
    }

    // ---------------------------------------------------------------- exports
    degDf.write.mode("overwrite").parquet(s"$GOLD/degrees_graphx")
    ccDf.write.mode("overwrite").parquet(s"$GOLD/connected_components_graphx")
    prDf.write.mode("overwrite").parquet(s"$GOLD/pagerank_graphx")
    timings.toSeq.toDF("mesure", "secondes").coalesce(1).write.mode("overwrite").parquet(s"$GOLD/timings_graphx")
    println("Mesures GraphX : " + timings.map { case (k, v) => f"$k=$v%.3f" }.mkString(", "))
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("FastFood-Part6-GraphX").getOrCreate()
    run(spark)
    spark.stop()
  }
}

// Lancement depuis spark-shell -i (la session "spark" existe deja)
GraphXAnalysis.run(spark)
System.exit(0)
