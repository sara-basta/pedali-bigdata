// =============================================================================
// Partie 6 - GraphX (Scala) : degrés, PageRank, composantes connexes, plus courts chemins
//
// Prérequis : notebooks/p6_graphframes.py a écrit lake/gold/graph_export/{vertices,edges}
// (mêmes sommets et arêtes que le GraphFrame : graphe agrégé, sans boucles ni orphelins).
//
// Lancement (le script se termine par System.exit et rend la main) :
//   docker exec -it jupyter bash graphx/run_graphx.sh
// (run_graphx.sh contient la commande spark-shell complète : --master, --packages S3A,
//  --conf fs.s3a.*, -i /opt/pedali/graphx/GraphAnalysis.scala)
// =============================================================================
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "8")

val LAKE      = sys.env.getOrElse("PEDALI_LAKE", "s3a://lake")
val EXPORT    = s"$LAKE/gold/graph_export"          // écrit par p6_graphframes.py
val GF_OUT    = s"$LAKE/gold/graph_analysis"        // résultats GraphFrames (comparaison)
val OUT       = s"$LAKE/gold/graphx_results"        // résultats GraphX
val LANDMARKS = Seq("S-CAS-001", "S-RAB-001", "S-MAR-001", "S-TNG-001")  // gare principale de chaque ville
val PR_ITER   = 20       // mêmes paramètres que GraphFrames (pageRank maxIter=20, reset=0.15)
val PR_RESET  = 0.15
val PR_TOL    = 0.0001   // variante dynamique : itère jusqu'à variation < tolérance

val timings = scala.collection.mutable.LinkedHashMap[String, Double]()
def timed[T](label: String)(f: => T): T = {
  val t0 = System.nanoTime()
  val r = f
  val s = (System.nanoTime() - t0) / 1e9
  timings(label) = s
  println(f"[$s%8.3f s] $label")
  r
}

// Attributs typés des sommets et des arêtes
case class Station(stationId: String, name: String, city: String, zoneType: String, capacity: Int)
case class Trip(nbTrajets: Long, dureeMoyS: Double, distanceMoyKm: Double)

println("=" * 78)
println(s"GraphX - lecture de $EXPORT")
println("=" * 78)

// ---------------------------------------------------------------- 1. Lecture des exports Parquet
val verticesDF = spark.read.parquet(s"$EXPORT/vertices")
val edgesDF    = spark.read.parquet(s"$EXPORT/edges")

// ---------------------------------------------------------------- 2. station_id (String) -> VertexId (Long)
// GraphX n'accepte que des identifiants Long. On trie les station_id puis zipWithIndex :
// identifiant dense (0..n-1), stable d'une exécution à l'autre tant que le référentiel ne
// change pas, et SANS collision (contrairement à un hash). La table de correspondance est
// conservée (et écrite) pour retraduire les résultats.
val idMap: RDD[(String, VertexId)] = verticesDF.select("id").as[String].rdd
  .sortBy(identity).zipWithIndex().cache()
val idMapDF  = idMap.toDF("station_id", "vid")
val vidToSid = idMap.map(_.swap).collectAsMap()          // 400 entrées : tient sur le driver
val sidToVid = idMap.collectAsMap()

// ---------------------------------------------------------------- 3. Graph(verticesRDD, edgesRDD)
val verticesRDD: RDD[(VertexId, Station)] = verticesDF
  .join(idMapDF, verticesDF("id") === idMapDF("station_id"))
  .select("vid", "station_id", "name", "city", "zone_type", "capacity").rdd
  .map(r => (r.getLong(0), Station(r.getString(1), r.getString(2), r.getString(3), r.getString(4), r.getInt(5))))

val edgesRDD: RDD[Edge[Trip]] = edgesDF
  .join(idMapDF.withColumnRenamed("station_id", "src").withColumnRenamed("vid", "src_vid"), "src")
  .join(idMapDF.withColumnRenamed("station_id", "dst").withColumnRenamed("vid", "dst_vid"), "dst")
  .select("src_vid", "dst_vid", "nb_trajets", "duree_moy_s", "distance_moy_km").rdd
  .map(r => Edge(r.getLong(0), r.getLong(1), Trip(r.getLong(2), r.getDouble(3), r.getDouble(4))))

val graph: Graph[Station, Trip] = timed("construction Graph + cache") {
  val g = Graph(verticesRDD, edgesRDD, Station("?", "?", "?", "?", 0)).cache()
  g.vertices.count(); g.edges.count(); g
}
println(s"Graphe : ${graph.numVertices} sommets, ${graph.numEdges} arêtes orientées")

def stationName(vid: VertexId): String = vidToSid.getOrElse(vid, s"#$vid")
val cityOf: Map[VertexId, String] = graph.vertices.mapValues(_.city).collect().toMap

// ---------------------------------------------------------------- 4a. Degrés
val inDeg  = timed("GraphX inDegrees")  { val d = graph.inDegrees.cache();  d.count(); d }
val outDeg = timed("GraphX outDegrees") { val d = graph.outDegrees.cache(); d.count(); d }
val deg    = timed("GraphX degrees")    { val d = graph.degrees.cache();    d.count(); d }
// Solde net pondéré (arrivées - départs) : même calcul que aggregateMessages de GraphFrames
val net = timed("GraphX aggregateMessages (solde net)") {
  val n = graph.aggregateMessages[Long](
    ctx => { ctx.sendToDst(ctx.attr.nbTrajets); ctx.sendToSrc(-ctx.attr.nbTrajets) }, _ + _).cache()
  n.count(); n
}
val degreesDF = graph.vertices
  .leftJoin(deg)((_, st, d) => (st, d.getOrElse(0)))
  .leftJoin(inDeg)((_, a, d) => (a._1, a._2, d.getOrElse(0)))
  .leftJoin(outDeg)((_, a, d) => (a._1, a._2, a._3, d.getOrElse(0)))
  .leftJoin(net)((_, a, n) => (a._1.stationId, a._1.city, a._2, a._3, a._4, n.getOrElse(0L)))
  .map { case (vid, (sid, city, d, i, o, n)) => (sid, city, vid, d, i, o, n) }
  .toDF("station_id", "city", "vid", "degree", "inDegree", "outDegree", "solde_net")
println("\n--- Top 10 degrés (GraphX)")
degreesDF.orderBy(desc("degree"), asc("station_id")).show(10, false)

// ---------------------------------------------------------------- 4b. PageRank
// staticPageRank : nombre d'itérations fixe (comparable à GraphFrames maxIter=20)
// pageRank(tol)  : version dynamique, s'arrête quand plus aucun rang ne varie de plus de tol
// NB : GraphX ignore le poids des arêtes (nb_trajets) : chaque arête compte pareil.
val prStatic = timed(s"GraphX staticPageRank(numIter=$PR_ITER, reset=$PR_RESET)") {
  val v = graph.staticPageRank(PR_ITER, PR_RESET).vertices.cache(); v.count(); v
}
val prDyn = timed(s"GraphX pageRank(tol=$PR_TOL, reset=$PR_RESET)") {
  val v = graph.pageRank(PR_TOL, PR_RESET).vertices.cache(); v.count(); v
}
val pagerankDF = prStatic.join(prDyn).map { case (vid, (s, d)) =>
  (stationName(vid), cityOf.getOrElse(vid, "?"), vid, s, d) }
  .toDF("station_id", "city", "vid", "pagerank_static", "pagerank_tol")
println("\n--- Top 10 PageRank (GraphX, stations les plus centrales)")
pagerankDF.join(verticesDF.select(col("id").as("station_id"), col("name"), col("zone_type")), "station_id")
  .select("station_id", "name", "city", "zone_type", "pagerank_static", "pagerank_tol")
  .orderBy(desc("pagerank_static")).show(10, false)

// ---------------------------------------------------------------- 4c. Composantes connexes
// Composante faiblement connexe (sens des arêtes ignoré) ; identifiant = plus petit VertexId
val cc = timed("GraphX connectedComponents") { val c = graph.connectedComponents().vertices.cache(); c.count(); c }
val componentsDF = cc.map { case (vid, comp) => (stationName(vid), cityOf.getOrElse(vid, "?"), vid, comp, stationName(comp)) }
  .toDF("station_id", "city", "vid", "component", "component_min_station")
println("\n--- Composantes connexes : nombre par ville (attendu : 1 par ville, aucun lien inter-villes)")
componentsDF.groupBy("city").agg(countDistinct("component").as("composantes"), count("*").as("stations"))
  .orderBy("city").show(false)
println(s"Composantes au total : ${componentsDF.select("component").distinct().count()}")

// ---------------------------------------------------------------- 5. Plus courts chemins vers les gares
// ShortestPaths.run calcule, pour CHAQUE sommet, le nombre minimal d'arêtes à parcourir
// DANS LE SENS des arêtes (départ -> arrivée) pour ATTEINDRE chaque landmark : c'est donc
// « combien de trajets enchaînés faut-il depuis cette station pour arriver à la gare ».
// Distances en sauts (non pondérées : ni durée ni distance). Une gare d'une autre ville
// est inaccessible (absente de la Map).
val landmarkVids = LANDMARKS.flatMap(sidToVid.get)
val sp = timed("GraphX ShortestPaths vers 4 gares") {
  val s = ShortestPaths.run(graph, landmarkVids).vertices.cache(); s.count(); s
}
val gareOfCity = LANDMARKS.flatMap(l => sidToVid.get(l).map(v => cityOf(v) -> v)).toMap
val shortestDF = sp.map { case (vid, dists) =>
  val city = cityOf.getOrElse(vid, "?")
  val gare = gareOfCity.get(city)
  val d = gare.flatMap(dists.get)
  (stationName(vid), city, gare.map(stationName).getOrElse("?"), d.map(_.toInt),
   dists.map { case (l, h) => s"${stationName(l)}:$h" }.toSeq.sorted.mkString(","))
}.toDF("station_id", "city", "gare_reference", "sauts_vers_gare", "distances_tous_landmarks")
println("\n--- Sauts nécessaires pour rejoindre la gare principale de sa ville")
shortestDF.groupBy("city", "gare_reference")
  .agg(count("sauts_vers_gare").as("stations_qui_atteignent"), count("*").as("stations"),
       round(avg("sauts_vers_gare"), 2).as("sauts_moyens"), max("sauts_vers_gare").as("sauts_max"))
  .orderBy("city").show(false)
println("--- Stations les plus éloignées de leur gare (en sauts)")
shortestDF.orderBy(desc_nulls_first("sauts_vers_gare"), asc("station_id")).show(10, false)

// ---------------------------------------------------------------- 6. Écriture + comparaison
def save(df: DataFrame, name: String): Unit = {
  df.coalesce(1).write.mode("overwrite").parquet(s"$OUT/$name")
  println(s"  $name -> $OUT/$name")
}
println("\nÉcriture des résultats GraphX")
save(idMapDF, "vertex_ids")
save(degreesDF, "degrees")
save(pagerankDF, "pagerank")
save(componentsDF, "components")
save(shortestDF, "shortest_paths")
save(timings.toSeq.toDF("etape", "secondes"), "timings")

println("\n" + "=" * 78)
println("Comparaison GraphX vs GraphFrames (même graphe agrégé)")
println("=" * 78)
val gfDeg = spark.read.parquet(s"$GF_OUT/result_type=degrees")
  .select(col("station_id"), col("degree").as("gf_degree"), col("inDegree").as("gf_in"),
          col("outDegree").as("gf_out"), col("solde_net").as("gf_solde"))
val cmpDeg = degreesDF.join(gfDeg, "station_id")
val degDiff = cmpDeg.filter(col("degree") =!= col("gf_degree") || col("inDegree") =!= col("gf_in") ||
  col("outDegree") =!= col("gf_out") || col("solde_net") =!= col("gf_solde")).count()
println(s"Degrés : ${cmpDeg.count()} stations comparées, $degDiff différence(s) (degree, in, out, solde net)")

val gfPr = spark.read.parquet(s"$GF_OUT/result_type=pagerank").select(col("station_id"), col("pagerank").as("gf_pagerank"))
val cmpPr = pagerankDF.join(gfPr, "station_id")
  .withColumn("ecart", abs(col("pagerank_static") - col("gf_pagerank")))
cmpPr.agg(count("*").as("stations"), max("ecart").as("ecart_max"), avg("ecart").as("ecart_moyen"),
          corr("pagerank_static", "gf_pagerank").as("correlation")).show(false)
println("--- Top 10 PageRank côte à côte")
cmpPr.select("station_id", "city", "pagerank_static", "gf_pagerank", "pagerank_tol", "ecart")
  .orderBy(desc("pagerank_static")).show(10, false)
val topGx = cmpPr.orderBy(desc("pagerank_static")).limit(10).select("station_id").as[String].collect().toSet
val topGf = cmpPr.orderBy(desc("gf_pagerank")).limit(10).select("station_id").as[String].collect().toSet
println(s"Stations communes aux deux top 10 : ${(topGx intersect topGf).size} / 10")

println("\n--- Temps d'exécution (s)")
val gfTimes = scala.util.Try(spark.read.parquet(s"$GF_OUT/result_type=timings")
  .select("etape", "secondes").as[(String, Double)].collect().toSeq).getOrElse(Seq.empty)
println("GraphX :")
timings.foreach { case (k, v) => println(f"  $v%8.3f  $k") }
println("GraphFrames (p6_graphframes.py) :")
gfTimes.foreach { case (k, v) => println(f"  $v%8.3f  $k") }

spark.stop()
System.exit(0)
