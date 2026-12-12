"""Partie 6 - Analyse de graphes avec GraphFrames (PySpark).  [version 2 : correctif OOM]

Graphe orienté stations -> stations construit à partir de la couche Silver :
  sommets = stations du référentiel (id = station_id)
  arêtes  = trajets ENDED agrégés par couple (src = start_station, dst = end_station)

Lancement (après la Partie 3, ou la Partie 5 en mode replay) :
    docker exec -it jupyter python notebooks/p6_graphframes.py
puis la Partie GraphX (Scala), qui relit les exports de ce script : voir graphx/GraphAnalysis.scala

Variables d'environnement (facultatives) :
    P6_SOURCE        couche Silver lue (défaut lake/silver/trips_history, écrite par la Partie 3 :
                     7 jours d'historique, donc toutes les périodes). Variante streaming :
                     P6_SOURCE=s3a://lake/silver/trips_clean_trips_replay (Partie 5)
    P6_MOTIF_MIN     nb min de trajets d'une arête pour la recherche de motifs (défaut 5)
    P6_CORRIDOR_MIN  nb min de trajets par tronçon d'un corridor A->B->C (défaut 15)
    P6_SEUIL_RATIO   seuil |solde net par jour| / capacité pour le rééquilibrage (défaut 0.25)
    P6_MAX_DIST_KM   distance max d'un couple source -> cible proposé (défaut 3 km)
    P6_VIZ_CITY      ville dessinée (défaut Marrakech)
"""
import glob
import json
import os
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from pedali_common import (CHECKPOINTS, GOLD, PKG_GRAPHFRAMES, SILVER, VALID_CITIES, get_spark,
                           read_stations)

SOURCE = os.getenv("P6_SOURCE", f"{SILVER}/trips_history")
OUT = f"{GOLD}/graph_analysis"            # résultats, un sous-dossier result_type=... par type
EXPORT = f"{GOLD}/graph_export"           # sommets / arêtes relus par GraphX (Scala)
CKPT_DIR = f"{CHECKPOINTS}/p6_graphframes"

MOTIF_MIN = int(os.getenv("P6_MOTIF_MIN", "5"))
CORRIDOR_MIN = int(os.getenv("P6_CORRIDOR_MIN", "15"))
SEUIL_RATIO = float(os.getenv("P6_SEUIL_RATIO", "0.25"))
MAX_DIST_KM = float(os.getenv("P6_MAX_DIST_KM", "3"))
PR_RESET, PR_ITER = 0.15, 20              # mêmes paramètres que staticPageRank côté GraphX
VIZ_CITY = os.getenv("P6_VIZ_CITY", "Marrakech")
CAPTURES = os.getenv("P6_CAPTURES", "/opt/pedali/report/captures")
SORTIES = os.getenv("P6_SORTIES", "/opt/pedali/report/sorties")

# Scénarios injectés par producer.py (à retrouver, point 6 de l'énoncé)
DRAIN_STATION = "S-CAS-074"
TOUR_LOOP = ["S-MAR-002", "S-MAR-004", "S-MAR-005"]
FAULTY_VEHICLE = "V-SC-0137"

SPARK_CONF = {
    "spark.sql.shuffle.partitions": "8",          # petit graphe : inutile d'avoir 200 tâches
    "spark.sql.session.timeZone": "UTC",
    "spark.driver.memory": "2g",                  # motifs find() + plans itératifs (défaut 1g)
    # AQE désactivé : à chaque étape, AdaptiveSparkPlanExec régénère le texte complet du plan
    # (explainString). Les algorithmes itératifs de GraphFrames produisent des plans énormes
    # -> OutOfMemoryError dans le driver. Sur un graphe de 400 sommets, AQE n'apporte rien.
    "spark.sql.adaptive.enabled": "false",
}

timings = {}


def timed(label, fn):
    """Exécute une action Spark et mémorise son temps (comparaison avec GraphX)."""
    t0 = time.time()
    result = fn()
    timings[label] = round(time.time() - t0, 3)
    print(f"[{timings[label]:7.3f} s] {label}")
    return result


def show(df, n=20, title=None):
    if title:
        print(f"\n--- {title}")
    df.show(n, truncate=False)


def import_graphframes(spark):
    """Module Python graphframes : il est DANS le jar téléchargé par spark.jars.packages.

    Lancé avec `python`, PySpark ajoute normalement les jars des packages au sys.path
    (spark.submit.pyFiles). Si l'import échoue quand même, on ajoute le jar à la main avec
    addPyFile (driver + executors) : aucune dépendance pip supplémentaire n'est nécessaire.
    """
    try:
        from graphframes import GraphFrame
        return GraphFrame
    except ImportError:
        pass
    jars = [j for j in spark.sparkContext.getConf().get("spark.jars", "").split(",") if "graphframes" in j]
    jars += glob.glob(os.path.expanduser("~/.ivy2/jars/graphframes_graphframes-*.jar"))
    if not jars:
        raise ImportError("jar GraphFrames introuvable : vérifier PKG_GRAPHFRAMES et l'accès Internet")
    spark.sparkContext.addPyFile(jars[0].replace("file://", ""))
    from graphframes import GraphFrame
    return GraphFrame


def period_col(ts="event_ts"):
    """Période du trajet (heure UTC de event_ts) ; le week-end est séparé (pas de pendulaires)."""
    h = F.hour(ts)
    return (F.when(F.dayofweek(ts).isin(1, 7), "weekend")      # 1 = dimanche, 7 = samedi
            .when((h >= 6) & (h < 10), "matin")
            .when((h >= 10) & (h < 16), "journee")
            .when((h >= 16) & (h < 20), "soir")
            .otherwise("nuit"))


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance à vol d'oiseau entre deux points (colonnes en degrés), en km."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = (F.sin(dlat / 2) ** 2
         + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return F.lit(2 * 6371.0) * F.asin(F.sqrt(a))


def write_result(df, result_type):
    """Gold : lake/gold/graph_analysis/result_type=<type>/city=<ville>/part-*.parquet.

    Chaque type de résultat a son propre schéma : on écrit donc un dossier par type
    (nommé à la manière Hive), partitionné par ville à l'intérieur. Pour relire un type :
    spark.read.parquet(".../graph_analysis/result_type=pagerank").
    """
    path = f"{OUT}/result_type={result_type}"
    # coalesce(1) : quelques centaines de lignes, inutile d'écrire 8 petits fichiers par ville
    df.coalesce(1).write.mode("overwrite").partitionBy("city").parquet(path)
    return path


def main():
    spark = get_spark("pedali-p6-graphframes", [PKG_GRAPHFRAMES], conf=SPARK_CONF)
    sc = spark.sparkContext
    sc.setLogLevel("WARN")
    sc.setCheckpointDir(CKPT_DIR)       # exigé par connectedComponents de GraphFrames (et utile aux itérations)
    GraphFrame = import_graphframes(spark)
    from graphframes.lib import AggregateMessages as AM

    print("=" * 78)
    print(f"Source Silver : {SOURCE}")
    print(f"Seuils : motifs >= {MOTIF_MIN} trajets, corridors >= {CORRIDOR_MIN}, "
          f"|solde/jour|/capacité >= {SEUIL_RATIO}, couples <= {MAX_DIST_KM} km")
    print("=" * 78)

    # ------------------------------------------------------------ 1. Préparation des données
    silver = spark.read.parquet(SOURCE)
    if "event_ts" not in silver.columns:
        silver = silver.withColumn("event_ts", F.to_timestamp("event_time"))
    ended = (silver.filter(F.col("status") == "ENDED").dropDuplicates(["trip_id"])
             .select("trip_id", "city", F.col("start_station").alias("src"),
                     F.col("end_station").alias("dst"), "duration_s", "distance_km", "event_ts",
                     F.to_date("event_ts").alias("date"), period_col().alias("period"))
             .cache())
    n_ended = timed("trajets ENDED dédoublonnés", ended.count)

    vertices = (read_stations(spark)
                .select(F.col("station_id").alias("id"), "name", "city", "district", "zone_type",
                        "capacity", "latitude", "longitude")
                .cache())
    ids = vertices.select("id")

    # Arêtes orphelines : une extrémité absente du référentiel (ex. S-CAS-9xx de producer.py)
    known = (ended.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
             .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))
    orphans = ended.join(known.select("trip_id"), "trip_id", "left_anti")
    n_orphans = orphans.count()
    # Boucles (départ = arrivée : balades circulaires) : traitées à part, hors graphe
    loops_trips = known.filter(F.col("src") == F.col("dst"))
    n_loops = loops_trips.count()
    trips_ok = known.filter(F.col("src") != F.col("dst"))
    print(f"Trajets ENDED : {n_ended} | orphelins exclus : {n_orphans} | boucles mises à part : "
          f"{n_loops} | utilisés dans le graphe : {trips_ok.count()}")
    show(orphans.groupBy("city").agg(F.count("*").alias("trajets_orphelins"),
                                     F.collect_set("dst").alias("stations_inconnues")),
         title="Arêtes orphelines (extrémité hors référentiel)")

    def agg_edges(df, keys):
        return (df.groupBy(*keys)
                .agg(F.count("*").alias("nb_trajets"),
                     F.round(F.avg("duration_s"), 1).alias("duree_moy_s"),
                     F.round(F.avg("distance_km"), 2).alias("distance_moy_km"),
                     F.round(F.sum("distance_km"), 1).alias("distance_totale_km")))

    # Arêtes par période (multigraphe : un couple peut avoir jusqu'à 5 arêtes) et agrégées
    edges_period = agg_edges(trips_ok, ["src", "dst", "period"]).cache()
    edges = agg_edges(trips_ok, ["src", "dst"]).cache()
    loops = (agg_edges(loops_trips, ["src", "dst"]).withColumnRenamed("src", "station_id").drop("dst")
             .join(vertices.select(F.col("id").alias("station_id"), "city"), "station_id"))

    # ------------------------------------------------------------ 2. GraphFrame + contrôles
    g = GraphFrame(vertices, edges)                      # graphe agrégé (motifs, PageRank)
    g_period = GraphFrame(vertices, edges_period)        # même graphe, une arête par période
    print(f"\nGraphe : {g.vertices.count()} sommets, {g.edges.count()} arêtes agrégées, "
          f"{g_period.edges.count()} arêtes (src, dst, period)")

    v_city = vertices.select("id", "city")
    e_city = (g.edges.join(v_city.withColumnRenamed("id", "src").withColumnRenamed("city", "city_src"), "src")
              .join(v_city.withColumnRenamed("id", "dst").withColumnRenamed("city", "city_dst"), "dst"))
    inter = e_city.filter(F.col("city_src") != F.col("city_dst")).count()
    controls = (vertices.groupBy("city").agg(F.count("*").alias("sommets"))
                .join(e_city.groupBy(F.col("city_src").alias("city"))
                      .agg(F.count("*").alias("aretes"), F.sum("nb_trajets").alias("trajets")), "city", "left")
                .orderBy("city"))
    show(controls, title="Contrôles par ville")
    print(f"Arêtes inter-villes : {inter} (attendu 0 : un trajet commence et finit dans la même ville)")
    print("Arêtes orphelines restantes dans le graphe : "
          f"{g.edges.join(ids.withColumnRenamed('id', 'src'), 'src', 'left_anti').count() + g.edges.join(ids.withColumnRenamed('id', 'dst'), 'dst', 'left_anti').count()}"
          " (attendu 0)")

    # ------------------------------------------------------------ 3a. Degrés (GraphFrames)
    deg = (g.degrees.join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
           .join(vertices.select("id"), "id", "right").fillna(0).cache())
    timed("GraphFrames degrees / inDegrees / outDegrees", deg.count)
    # Degrés pondérés par le nombre de trajets + solde net via aggregateMessages :
    # chaque arête envoie +nb_trajets à sa destination (arrivées) et -nb_trajets à sa source.
    net = g.aggregateMessages(F.sum(AM.msg).alias("solde_net"),
                              sendToSrc=-AM.edge["nb_trajets"], sendToDst=AM.edge["nb_trajets"])
    w_in = g.edges.groupBy(F.col("dst").alias("id")).agg(F.sum("nb_trajets").alias("arrivees"))
    w_out = g.edges.groupBy(F.col("src").alias("id")).agg(F.sum("nb_trajets").alias("departs"))
    degrees = (vertices.select("id", "name", "city", "zone_type", "capacity")
               .join(deg, "id", "left").join(w_in, "id", "left").join(w_out, "id", "left")
               .join(net, "id", "left").fillna(0)
               .withColumnRenamed("id", "station_id").cache())
    show(degrees.orderBy(F.desc("degree")).limit(10), title="Top 10 degrés (non pondérés)")
    show(degrees.orderBy("solde_net").limit(5), title="Soldes nets les plus négatifs (stations qui se vident)")
    show(degrees.orderBy(F.desc("solde_net")).limit(5), title="Soldes nets les plus positifs (stations qui saturent)")

    # ------------------------------------------------------------ 3b. Solde net par période
    days = ended.select("date", "period").distinct().groupBy("period").agg(F.count("*").alias("nb_jours"))
    arr_p = g_period.edges.groupBy(F.col("dst").alias("station_id"), "period").agg(F.sum("nb_trajets").alias("arrivees"))
    dep_p = g_period.edges.groupBy(F.col("src").alias("station_id"), "period").agg(F.sum("nb_trajets").alias("departs"))
    balance = (arr_p.join(dep_p, ["station_id", "period"], "full").fillna(0)
               .join(days, "period")
               .join(vertices.select(F.col("id").alias("station_id"), "name", "city", "zone_type",
                                     "capacity", "latitude", "longitude"), "station_id")
               .withColumn("solde_net", F.col("arrivees") - F.col("departs"))
               .withColumn("solde_par_jour", F.round(F.col("solde_net") / F.col("nb_jours"), 2))
               .withColumn("ratio_capacite", F.round(F.col("solde_par_jour") / F.col("capacity"), 3))
               .cache())
    # Flux pendulaires : solde moyen par type de zone et par période
    show(balance.groupBy("zone_type").pivot("period", ["matin", "journee", "soir", "nuit", "weekend"])
         .agg(F.round(F.avg("solde_par_jour"), 2)).orderBy("zone_type"),
         title="Solde net moyen par jour, par type de zone et période (pendulaires)")

    # ------------------------------------------------------------ 3c. Motifs avec find()
    # Sous-graphe des arêtes fréquentes : limite l'explosion combinatoire des jointures de find()
    gs = GraphFrame(vertices, g.edges.filter(F.col("nb_trajets") >= MOTIF_MIN))
    print(f"\nSous-graphe des motifs : {gs.edges.count()} arêtes avec >= {MOTIF_MIN} trajets")

    allers = (
        gs.find("(a)-[e1]->(b); (b)-[e2]->(a)")
        .filter(F.col("a.id") < F.col("b.id"))           # chaque paire une seule fois
        .select(F.col("a.city").alias("city"), F.lit("aller_retour").alias("motif"),
                F.concat_ws(" <-> ", "a.id", "b.id").alias("stations"),
                F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"),
                F.lit(None).cast("string").alias("station_c"),
                F.array("e1.nb_trajets", "e2.nb_trajets").alias("trajets_par_troncon"),
                F.least("e1.nb_trajets", "e2.nb_trajets").alias("flux_min"),
                (F.col("e1.nb_trajets") + F.col("e2.nb_trajets")).alias("trajets_total"))
        .cache())
    timed("find aller-retour", allers.count)
    show(allers.orderBy(F.desc("trajets_total")).limit(10), title="Allers-retours les plus fréquents")

    boucles = (
        gs.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
        # une seule rotation par cycle orienté : a est la plus petite des 3 stations
        .filter((F.col("a.id") < F.col("b.id")) & (F.col("a.id") < F.col("c.id")))
        .select(F.col("a.city").alias("city"), F.lit("boucle_3").alias("motif"),
                F.concat_ws(" -> ", "a.id", "b.id", "c.id", "a.id").alias("stations"),
                F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"),
                F.col("c.id").alias("station_c"),
                F.array("e1.nb_trajets", "e2.nb_trajets", "e3.nb_trajets").alias("trajets_par_troncon"),
                F.least("e1.nb_trajets", "e2.nb_trajets", "e3.nb_trajets").alias("flux_min"),
                (F.col("e1.nb_trajets") + F.col("e2.nb_trajets") + F.col("e3.nb_trajets"))
                .alias("trajets_total"))
        .cache())
    timed("find boucle de 3 stations", boucles.count)
    show(boucles.orderBy(F.desc("flux_min")).limit(10), title="Boucles de 3 stations (flux minimal par tronçon)")

    gc = GraphFrame(vertices, g.edges.filter(F.col("nb_trajets") >= CORRIDOR_MIN))
    corridors = (
        gc.find("(a)-[e1]->(b); (b)-[e2]->(c)")
        .filter(F.col("a.id") != F.col("c.id"))
        .select(F.col("a.city").alias("city"), F.lit("corridor").alias("motif"),
                F.concat_ws(" -> ", "a.id", "b.id", "c.id").alias("stations"),
                F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"),
                F.col("c.id").alias("station_c"),
                F.array("e1.nb_trajets", "e2.nb_trajets").alias("trajets_par_troncon"),
                F.least("e1.nb_trajets", "e2.nb_trajets").alias("flux_min"),
                (F.col("e1.nb_trajets") + F.col("e2.nb_trajets")).alias("trajets_total"))
        .cache())
    timed("find corridor A->B->C", corridors.count)
    show(corridors.orderBy(F.desc("flux_min")).limit(10), title=f"Corridors A->B->C (tronçons >= {CORRIDOR_MIN} trajets)")
    show(g.edges.orderBy(F.desc("nb_trajets")).limit(10), title="Arêtes (corridors directs) les plus fréquentées")
    motifs = allers.unionByName(boucles).unionByName(corridors)

    # ------------------------------------------------------------ 5. PageRank + composantes
    # pageRank et connectedComponents calculent dès l'appel (itérations) : on chronomètre
    # l'appel ET la matérialisation du résultat.
    def run_pagerank():
        df = (g.pageRank(resetProbability=PR_RESET, maxIter=PR_ITER).vertices
              .select(F.col("id").alias("station_id"), "name", "city", "zone_type",
                      F.round("pagerank", 6).alias("pagerank"))
              .cache())
        df.count()
        return df

    def run_components():
        # algorithm="graphx" : l'implémentation par défaut de GraphFrames ("graphframes")
        # enchaîne des jointures de DataFrames et des checkpoints ; avec GraphFrames 0.8.4 /
        # Spark 3.5, la description du plan (InMemoryRelation.toString) grossit à chaque
        # itération et fait déborder la mémoire du driver (OutOfMemoryError: Java heap space).
        # La variante "graphx" délègue le calcul à GraphX (Pregel) : même résultat, sans ce problème.
        df = (g.connectedComponents(algorithm="graphx")
              .select(F.col("id").alias("station_id"), "city", "component").cache())
        df.count()
        return df

    pr = timed(f"GraphFrames pageRank (maxIter={PR_ITER}, reset={PR_RESET})", run_pagerank)
    show(pr.orderBy(F.desc("pagerank")).limit(10), title="Top 10 PageRank (GraphFrames)")
    cc = timed("GraphFrames connectedComponents (algorithm=graphx)", run_components)
    show(cc.groupBy("city").agg(F.countDistinct("component").alias("composantes"),
                                F.count("*").alias("stations")).orderBy("city"),
         title="Composantes connexes par ville (stations sans trajet = composante isolée)")

    # ------------------------------------------------------------ 6. Rééquilibrage
    pr_norm = (pr.withColumn("pr_moy_ville", F.avg("pagerank").over(Window.partitionBy("city")))
               .select("station_id", "pagerank",
                       F.round(F.col("pagerank") / F.col("pr_moy_ville"), 3).alias("pr_relatif")))
    # corridor principal en sortie de chaque station et période (où partent ses vélos)
    w_top = Window.partitionBy("src", "period").orderBy(F.desc("nb_trajets"), "dst")
    top_out = (g_period.edges.withColumn("r", F.row_number().over(w_top)).filter("r = 1")
               .select(F.col("src").alias("station_id"), "period",
                       F.concat(F.col("dst"), F.lit(" ("), F.col("nb_trajets"), F.lit(" trajets)"))
                       .alias("corridor_sortant_principal")))
    stations_reco = (balance.join(pr_norm, "station_id", "left").join(top_out, ["station_id", "period"], "left")
                     .withColumn("action",
                                 F.when(F.col("ratio_capacite") <= -SEUIL_RATIO, "a_reapprovisionner")
                                 .when(F.col("ratio_capacite") >= SEUIL_RATIO, "a_delester"))
                     .filter(F.col("action").isNotNull())
                     # priorité : déséquilibre relatif, renforcé si la station est centrale
                     .withColumn("priorite", F.round(F.abs("ratio_capacite") * (1 + F.col("pr_relatif")), 3))
                     .withColumn("motif_reco", F.concat(
                         F.lit("solde "), F.col("solde_par_jour"), F.lit(" vélos/jour en "), F.col("period"),
                         F.lit(" pour "), F.col("capacity"), F.lit(" bornes ("),
                         F.round(F.col("ratio_capacite") * 100, 0).cast("int"), F.lit(" %), PageRank x"),
                         F.col("pr_relatif")))
                     .select("city", "period", "station_id", "name", "zone_type", "capacity", "arrivees",
                             "departs", "solde_par_jour", "ratio_capacite", "pagerank", "pr_relatif",
                             "action", "priorite", "corridor_sortant_principal", "motif_reco",
                             "latitude", "longitude")
                     .cache())
    show(stations_reco.drop("latitude", "longitude", "motif_reco").orderBy(F.desc("priorite")).limit(20),
         title=f"Stations à rééquilibrer (|solde/jour| / capacité >= {SEUIL_RATIO})")

    # Couples camion : station qui sature (surplus) -> station qui se vide (manque), même
    # ville et même période, la plus proche (haversine), à moins de MAX_DIST_KM si possible.
    surplus = stations_reco.filter(F.col("action") == "a_delester").select(
        "city", "period", F.col("station_id").alias("source"), F.col("solde_par_jour").alias("surplus"),
        F.col("latitude").alias("lat_s"), F.col("longitude").alias("lon_s"))
    deficit = stations_reco.filter(F.col("action") == "a_reapprovisionner").select(
        "city", "period", F.col("station_id").alias("cible"), F.col("solde_par_jour").alias("manque"),
        F.col("latitude").alias("lat_c"), F.col("longitude").alias("lon_c"), "priorite")
    w_near = Window.partitionBy("city", "period", "cible").orderBy("distance_km")
    pairs = (deficit.join(surplus, ["city", "period"])
             .withColumn("distance_km", F.round(haversine_km(F.col("lat_s"), F.col("lon_s"), F.col("lat_c"), F.col("lon_c")), 2))
             .withColumn("rang", F.row_number().over(w_near))
             .filter("rang = 1")
             .withColumn("dans_rayon", F.col("distance_km") <= MAX_DIST_KM)
             .withColumn("velos_par_jour", F.round(F.least(F.col("surplus"), -F.col("manque")), 1))
             .select("city", "period", "source", "cible", "distance_km", "dans_rayon",
                     "velos_par_jour", "priorite")
             .cache())
    show(pairs.orderBy(F.desc("priorite")).limit(20),
         title="Couples proposés pour les camions (source qui sature -> cible qui se vide)")
    rebalancing = (stations_reco.join(
        pairs.select("city", "period", F.col("cible").alias("station_id"),
                     F.col("source").alias("station_source_proposee"), "distance_km", "velos_par_jour"),
        ["city", "period", "station_id"], "left"))

    # ------------------------------------------------------------ Vérification des scénarios
    print("\n" + "=" * 78 + "\nScénarios injectés par producer.py")
    d = degrees.filter(F.col("station_id") == DRAIN_STATION).first()
    rank = degrees.filter(F.col("solde_net") < (d["solde_net"] if d else 0)).count() + 1 if d else None
    print(f"1) Station qui se vide {DRAIN_STATION} : "
          + (f"départs={d['departs']} arrivées={d['arrivees']} solde={d['solde_net']} "
             f"(rang {rank} des soldes les plus négatifs)" if d else "absente"))
    loop_key = " -> ".join(TOUR_LOOP + TOUR_LOOP[:1])
    hit = boucles.filter(F.col("stations") == loop_key).first()
    loop_rank = (boucles.filter(F.col("flux_min") > hit["flux_min"]).count() + 1) if hit else None
    print(f"2) Boucle touristique {loop_key} : "
          + (f"trouvée, tronçons {hit['trajets_par_troncon']} (rang {loop_rank} des boucles)" if hit
             else "non trouvée dans les motifs (baisser P6_MOTIF_MIN ?)"))
    print("3) Flux pendulaires : voir le tableau « solde net moyen par type de zone et période » :"
          " residentiel < 0 le matin et > 0 le soir, centre_affaires l'inverse.")
    faults = (silver.filter(F.col("status") == "FAULT_REPORTED").dropDuplicates(["trip_id"])
              .groupBy("vehicle_id").count().orderBy(F.desc("count")).limit(3).collect())
    print(f"4) Véhicule défaillant {FAULTY_VEHICLE} : top des pannes = "
          f"{[(r['vehicle_id'], r['count']) for r in faults]}")

    # ------------------------------------------------------------ 7. Exports Parquet
    print("\n" + "=" * 78 + "\nExports")
    t_all = {"degrees": degrees, "pagerank": pr, "components": cc, "motifs": motifs,
             "balance": balance, "rebalancing": rebalancing,
             "rebalancing_pairs": pairs, "loops": loops}
    for rt, df in t_all.items():
        print(f"  {rt:<18} -> {write_result(df, rt)}")
    timings_rows = [(k, float(v)) for k, v in timings.items()]
    write_result(spark.createDataFrame(timings_rows, "etape string, secondes double")
                 .withColumn("city", F.lit("ALL")), "timings")
    # Exports pour GraphX : mêmes sommets / arêtes (graphe agrégé, sans boucles ni orphelins)
    vertices.write.mode("overwrite").parquet(f"{EXPORT}/vertices")
    edges.write.mode("overwrite").parquet(f"{EXPORT}/edges")
    edges_period.write.mode("overwrite").parquet(f"{EXPORT}/edges_period")
    print(f"  export GraphX      -> {EXPORT}/vertices, {EXPORT}/edges, {EXPORT}/edges_period")
    try:
        os.makedirs(SORTIES, exist_ok=True)
        with open(f"{SORTIES}/p6_timings.json", "w", encoding="utf-8") as f:
            json.dump(timings, f, indent=2, ensure_ascii=False)
    except OSError:
        pass

    # ------------------------------------------------------------ Visualisation d'une ville
    draw_city(VIZ_CITY, vertices, g.edges, pr, degrees)

    print("\nTemps GraphFrames (à comparer avec GraphX) :")
    for k, v in timings.items():
        print(f"  {v:8.3f} s  {k}")
    spark.stop()


def draw_city(city, vertices, edges, pr, degrees):
    """Réseau d'une ville : sommets à leurs coordonnées, taille ~ PageRank,
    couleur = solde net (rouge = se vide, bleu = sature), épaisseur des arêtes ~ nb_trajets."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("  (matplotlib absent : visualisation ignorée - voir docker/spark/requirements.txt)")
        return
    if city not in VALID_CITIES:
        return
    v = (vertices.filter(F.col("city") == city)
         .join(pr.select(F.col("station_id").alias("id"), "pagerank"), "id", "left")
         .join(degrees.select(F.col("station_id").alias("id"), "solde_net"), "id", "left")
         .fillna(0).toPandas().set_index("id"))
    e = edges.join(vertices.filter(F.col("city") == city).select(F.col("id").alias("src")), "src", "left_semi")
    e = e.filter(F.col("nb_trajets") >= 2).toPandas()
    fig, ax = plt.subplots(figsize=(11, 9))
    wmax = max(e["nb_trajets"].max(), 1) if len(e) else 1
    for _, r in e.iterrows():
        if r["src"] in v.index and r["dst"] in v.index:
            a, b = v.loc[r["src"]], v.loc[r["dst"]]
            ax.annotate("", xy=(b["longitude"], b["latitude"]), xytext=(a["longitude"], a["latitude"]),
                        arrowprops=dict(arrowstyle="-|>", lw=0.3 + 4.0 * r["nb_trajets"] / wmax,
                                        color="#555555", alpha=0.25 + 0.6 * r["nb_trajets"] / wmax,
                                        shrinkA=2, shrinkB=2, mutation_scale=6))
    lim = max(abs(v["solde_net"]).max(), 1)
    sc = ax.scatter(v["longitude"], v["latitude"], s=40 + 4000 * v["pagerank"] / max(v["pagerank"].sum(), 1e-9),
                    c=v["solde_net"], cmap="coolwarm_r", vmin=-lim, vmax=lim,
                    edgecolors="black", linewidths=0.4, zorder=3)
    labels = set(v.nlargest(5, "pagerank").index) | {s for s in TOUR_LOOP + [DRAIN_STATION] if s in v.index}
    for sid in sorted(labels):
        r = v.loc[sid]
        ax.text(r["longitude"], r["latitude"], f" {sid}", fontsize=7, zorder=4)
    plt.colorbar(sc, ax=ax, label="solde net (arrivées - départs) sur la période")
    ax.set_title(f"Pedali.ma - réseau de {city} : taille = PageRank, épaisseur = nb de trajets (>= 2)")
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    os.makedirs(CAPTURES, exist_ok=True)
    out = f"{CAPTURES}/p6_graphe_{city.lower()}.png"
    fig.savefig(out, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  visualisation      -> {out}")


if __name__ == "__main__":
    main()