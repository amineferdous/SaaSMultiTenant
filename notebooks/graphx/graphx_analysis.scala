// Partie 6 — Analyse GraphX (Scala) du graphe utilisateurs–rôles–ressources
//
// Lancement (conteneur jupyter, cluster standalone) : voir run_graphx.sh
// Entrées  : lake/silver/graph/vertices, lake/silver/graph/edges (Parquet écrits par le notebook 06)
// Sorties  : lake/gold/graph_analysis/graphx_{vertex_ids,degrees,components,pagerank}/ (par tenant)
//            results/timings_graphx.json
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._
import spark.implicits._

sc.setLogLevel("WARN")
val LAKE = "s3a://lake"
val OUT = s"$LAKE/gold/graph_analysis"
def secs(t0: Long) = math.round((System.nanoTime - t0) / 1e6) / 1000.0

val vertices = spark.read.parquet(s"$LAKE/silver/graph/vertices")
val edges = spark.read.parquet(s"$LAKE/silver/graph/edges")

// 1. VertexId numérique unique (Long) : rang de l'identifiant texte trié => stable d'une exécution à l'autre
val idMap = vertices.select("id").distinct.orderBy("id").rdd
  .map(_.getString(0)).zipWithIndex.toDF("id", "vid")
val v = vertices.join(idMap, "id")
idMap.join(vertices.select("id", "tenant_id"), "id")
  .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$OUT/graphx_vertex_ids")

// Arêtes intra-tenant uniquement : chaque graphe de tenant est isolé des autres
val e = edges.join(v.select($"id".as("src"), $"vid".as("src_vid"), $"tenant_id".as("src_t")), "src")
  .join(v.select($"id".as("dst"), $"vid".as("dst_vid"), $"tenant_id".as("dst_t")), "dst")
val crossTenant = e.filter($"src_t" =!= $"dst_t").count
println(s"Arêtes inter-tenant écartées des graphes GraphX : $crossTenant")

val tenants = vertices.select("tenant_id").distinct.as[String].collect.sorted
var timings = Map[String, Double]()
val degreeRows = collection.mutable.ArrayBuffer[(String, Long, Int, Int, Int)]()
val ccRows = collection.mutable.ArrayBuffer[(String, Long, Long)]()
val prRows = collection.mutable.ArrayBuffer[(String, Long, Double)]()

for (t <- tenants) {
  // 2. Graph(verticesRDD, edgesRDD) du tenant
  val vRDD: RDD[(VertexId, (String, String))] = v.filter($"tenant_id" === t)
    .select("vid", "id", "type").as[(Long, String, String)].rdd.map { case (vid, id, ty) => (vid, (id, ty)) }
  val eRDD: RDD[Edge[String]] = e.filter($"src_t" === t && $"dst_t" === t)
    .select("src_vid", "dst_vid", "relationship").as[(Long, Long, String)].rdd
    .map { case (s, d, rel) => Edge(s, d, rel) }
  val g = Graph(vRDD, eRDD).cache()
  println(s"\n===== Tenant $t : ${g.vertices.count} sommets, ${g.edges.count} arêtes =====")

  // 3a. Degrés (in, out, total)
  var t0 = System.nanoTime
  val deg = g.outerJoinVertices(g.inDegrees)((_, _, d) => d.getOrElse(0))
    .outerJoinVertices(g.outDegrees)((_, in, d) => (in, d.getOrElse(0)))
    .vertices.collect
  timings += (s"graphx_degrees_$t" -> secs(t0))
  deg.foreach { case (vid, (in, out)) => degreeRows += ((t, vid, in, out, in + out)) }
  val names = g.vertices.collectAsMap
  println("Top 5 degrés totaux : " + deg.sortBy { case (_, (i, o)) => -(i + o) }.take(5)
    .map { case (vid, (i, o)) => s"${names(vid)._1}=${i + o}" }.mkString(", "))

  // 3b. Composantes connexes
  t0 = System.nanoTime
  val cc = g.connectedComponents().vertices.collect
  timings += (s"graphx_connected_components_$t" -> secs(t0))
  cc.foreach { case (vid, comp) => ccRows += ((t, vid, comp)) }
  val sizes = cc.groupBy(_._2).map { case (c, xs) => (c, xs.length) }.toSeq.sortBy(-_._2)
  println(s"Composantes connexes : ${sizes.size} (tailles : ${sizes.map(_._2).take(5).mkString(", ")}${if (sizes.size > 5) ", ..." else ""})")

  // 3c. PageRank (tolérance 0,001)
  t0 = System.nanoTime
  val pr = g.pageRank(0.001).vertices.collect
  timings += (s"graphx_pagerank_$t" -> secs(t0))
  pr.foreach { case (vid, rank) => prRows += ((t, vid, rank)) }
  println("Top 5 PageRank : " + pr.sortBy(-_._2).take(5)
    .map { case (vid, r) => f"${names(vid)._1}%s (${names(vid)._2}%s)=$r%.3f" }.mkString(", "))
  g.unpersist()
}

// 4. Exports Parquet par tenant (identifiant texte rattaché pour la comparaison avec GraphFrames)
def withIds(df: org.apache.spark.sql.DataFrame) = df.join(idMap, "vid")
withIds(degreeRows.toSeq.toDF("tenant_id", "vid", "in_degree", "out_degree", "degree"))
  .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$OUT/graphx_degrees")
withIds(ccRows.toSeq.toDF("tenant_id", "vid", "component"))
  .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$OUT/graphx_components")
withIds(prRows.toSeq.toDF("tenant_id", "vid", "pagerank"))
  .write.mode("overwrite").partitionBy("tenant_id").parquet(s"$OUT/graphx_pagerank")

val json = timings.toSeq.sortBy(_._1).map { case (k, x) => s"""  "$k": $x""" }.mkString("{\n", ",\n", "\n}\n")
java.nio.file.Files.write(java.nio.file.Paths.get("/home/jovyan/work/results/timings_graphx.json"), json.getBytes("UTF-8"))
println("\nTemps GraphX (s) : " + timings.toSeq.sortBy(_._1).map { case (k, x) => s"$k=$x" }.mkString(", "))
println(s"Exports écrits dans $OUT/graphx_*")
System.exit(0)
