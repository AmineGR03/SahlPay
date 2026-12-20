// =====================================================================
// Partie 6 (point 4) - Analyse du meme graphe avec GraphX, en Scala.
//
// Lit les tables Parquet produites par jobs/partie6_graph_prepare.py,
// construit un Graph(verticesRDD, edgesRDD) avec org.apache.spark.graphx,
// puis calcule degrees, connectedComponents et pageRank sur le graphe des
// transferts. Les resultats sont exportes en Parquet pour etre compares a
// ceux de GraphFrames (point 5).
//
// Lancement (depuis le conteneur spark-master) :
//   ./scripts/run-graphx.sh
// soit, directement :
//   spark-shell --master spark://spark-master:7077 -i scala/partie6_graphx.scala
//
// GraphX n'a pas d'API Python : c'est la raison pour laquelle cette partie
// est en Scala, alors que GraphFrames s'utilise depuis PySpark.
// =====================================================================

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

// --- Parametres -------------------------------------------------------
val racine = sys.env.getOrElse("GRAPH_ROOT", "s3a://lake/gold/graph_analysis")

def chrono[T](libelle: String)(bloc: => T): T = {
  val debut = System.nanoTime()
  val resultat = bloc
  val duree = (System.nanoTime() - debut) / 1e9
  println(f"[duree] $libelle%-45s $duree%6.2f s")
  resultat
}

def banniere(titre: String): Unit = {
  println("\n" + "=" * 78)
  println(s"  $titre")
  println("=" * 78)
}

banniere("Partie 6 / GraphX - chargement des tables Parquet")
println(s"Racine : $racine")
println(s"Version de Spark : ${spark.version}")
println(s"Version de Scala : ${scala.util.Properties.versionNumberString}")

val sommetsDF = spark.read.parquet(s"$racine/vertices")
val aretesDF = spark.read.parquet(s"$racine/edges")
println(s"Sommets : ${sommetsDF.count()}")
println(s"Aretes  : ${aretesDF.count()}")

// --- Construction du graphe ------------------------------------------
// Chaque sommet porte son identifiant metier et son type ; le VertexId
// numerique est le vid calcule lors de la preparation, partage avec
// l'analyse GraphFrames pour que les deux parlent des memes sommets.
val verticesRDD: RDD[(VertexId, (String, String))] =
  sommetsDF.select("vid", "id", "type_sommet").rdd.map { ligne =>
    (ligne.getLong(0), (ligne.getString(1), ligne.getString(2)))
  }

// L'attribut d'arete retient la relation, le nombre de transactions et le
// montant total : les memes informations que du cote GraphFrames.
val edgesRDD: RDD[Edge[(String, Long, Double)]] =
  aretesDF.select("src_vid", "dst_vid", "relation", "nb_transactions", "montant_total")
    .rdd.map { ligne =>
      Edge(
        ligne.getLong(0),
        ligne.getLong(1),
        (ligne.getString(2), ligne.getLong(3), ligne.getDouble(4))
      )
    }

val graphe = Graph(verticesRDD, edgesRDD).cache()
println(s"numVertices : ${graphe.numVertices}")
println(s"numEdges    : ${graphe.numEdges}")

// --- 1. Degres --------------------------------------------------------
banniere("GraphX - degres")

val degresEntrants = chrono("inDegrees") { graphe.inDegrees.cache() }
val degresSortants = chrono("outDegrees") { graphe.outDegrees.cache() }
val degresTotaux = chrono("degrees") { graphe.degrees.cache() }

println("Dix sommets de plus fort degre entrant :")
degresEntrants.join(graphe.vertices)
  .map { case (vid, (degre, (id, typeSommet))) => (degre, id, typeSommet) }
  .sortBy(_._1, ascending = false)
  .take(10)
  .foreach { case (degre, id, typeSommet) =>
    println(f"  $id%-14s $typeSommet%-10s degre entrant = $degre")
  }

// --- 2. Composantes connexes sur le graphe des transferts -------------
banniere("GraphX - composantes connexes (graphe des transferts)")

// subgraph ne garde que les aretes TRANSFERS_TO : les appareils et les
// commercants relieraient artificiellement des comptes sans lien d'argent.
val grapheTransferts = graphe.subgraph(
  epred = arete => arete.attr._1 == "TRANSFERS_TO"
).cache()
println(s"Aretes de transfert : ${grapheTransferts.numEdges}")

val composantes = chrono("connectedComponents") {
  grapheTransferts.connectedComponents().vertices.cache()
}

val taillesComposantes = composantes
  .map { case (_, composante) => (composante, 1L) }
  .reduceByKey(_ + _)
  .cache()

println(s"Nombre de composantes : ${taillesComposantes.count()}")
println("Cinq plus grandes composantes :")
taillesComposantes.sortBy(_._2, ascending = false).take(5).foreach {
  case (composante, taille) => println(f"  composante $composante%-12s $taille sommets")
}

// --- 3. PageRank sur le graphe des transferts -------------------------
banniere("GraphX - PageRank (graphe des transferts)")

val pageRank = chrono("pageRank(tol = 0.0001)") {
  grapheTransferts.pageRank(0.0001).vertices.cache()
}

println("Dix comptes de plus forte centralite :")
pageRank.join(graphe.vertices)
  .map { case (vid, (score, (id, typeSommet))) => (score, id, typeSommet) }
  .sortBy(_._1, ascending = false)
  .take(10)
  .foreach { case (score, id, typeSommet) =>
    println(f"  $id%-14s $typeSommet%-10s pagerank = $score%.5f")
  }
println(
  "\nUn PageRank eleve signale un compte vers lequel converge beaucoup de\n" +
  "trafic. C'est une mesure de structure : un commerce populaire et un compte\n" +
  "collecteur y ressemblent. L'interpretation reste donc une piste d'examen."
)

// --- 4. Export des resultats -----------------------------------------
banniere("GraphX - export Parquet")

import spark.implicits._

val degresDF = degresTotaux
  .leftOuterJoin(degresEntrants)
  .leftOuterJoin(degresSortants)
  .join(graphe.vertices)
  .map { case (vid, (((total, entrant), sortant), (id, typeSommet))) =>
    (vid, id, typeSommet, total, entrant.getOrElse(0), sortant.getOrElse(0))
  }
  .toDF("vid", "id", "type_sommet", "degre", "degre_entrant", "degre_sortant")

degresDF.write.mode("overwrite").parquet(s"$racine/degres_graphx")

val composantesDF = composantes
  .join(graphe.vertices)
  .map { case (vid, (composante, (id, typeSommet))) => (vid, id, typeSommet, composante) }
  .toDF("vid", "id", "type_sommet", "composante")

composantesDF.write.mode("overwrite").parquet(s"$racine/composantes_graphx")

val pageRankDF = pageRank
  .join(graphe.vertices)
  .map { case (vid, (score, (id, typeSommet))) => (vid, id, typeSommet, score) }
  .toDF("vid", "id", "type_sommet", "pagerank")

pageRankDF.write.mode("overwrite").parquet(s"$racine/pagerank_graphx")

println(s"Ecrits : $racine/{degres_graphx, composantes_graphx, pagerank_graphx}")

// --- 5. Composantes de taille inhabituelle ---------------------------
banniere("GraphX - composantes connexes de taille inhabituelle")

val SEUIL_TAILLE_COMPOSANTE = 4
val composantesSuspectes = taillesComposantes
  .filter { case (_, taille) => taille >= SEUIL_TAILLE_COMPOSANTE }
  .count()
println(s"Composantes d'au moins $SEUIL_TAILLE_COMPOSANTE sommets : $composantesSuspectes")
println(
  "Une composante de transferts anormalement grande signale un groupe de\n" +
  "comptes qui s'echangent de l'argent en circuit ferme : c'est le quatrieme\n" +
  "critere de la liste motivee, celui que GraphFrames ne fournit pas ici."
)

banniere("Partie 6 / GraphX terminee")
println("Comparer maintenant avec GraphFrames :")
println("  ./scripts/submit.sh partie6_compare.py")

System.exit(0)
