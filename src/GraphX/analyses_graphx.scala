// TP6 - Composante 3 (étape 2) : analyses de graphe avec GraphX (SOMDA / KOUMA)
//
// Entrée  : ~/tp6/travail/graphe/sommets.csv et aretes.csv (construire_graphe.py)
// Sorties : ~/tp6/travail/resultats/graphe/ (CSV de chaque analyse + bilan_graphx.json)
//
// A. Contrôle du graphe : nombres de sommets et d'arêtes, identifiants uniques, aucune arête orpheline
// B. Structure : degrés par type de sommet, patients par moniteur et fièvres par chambre (aggregateMessages),
//    composantes connexes du graphe complet
// C. Connectivité du sous-graphe CONTACT : composantes connexes = groupes de patients reliés par une chaîne
//    de cohabitations (unité de dépistage en cas d'infection), triangles et coefficient de regroupement
// D. Importance : PageRank sur le sous-graphe CONTACT rendu symétrique (resetProb 0,15 ; tolérance 1e-4)
// E. Traçage : (1) plus courts chemins depuis le cas index (patient qui a le plus de fièvres) ;
//    (2) patients surveillés par le moniteur défaillant MON-PNE-07 détecté par le batch
//
//   spark-shell --master "local[2]" --driver-memory 1g -i ~/tp6/graphe/analyses_graphx.scala
//
// Tout le code est dans un objet : le shell le charge d'un bloc, puis la dernière ligne quitte le shell.

import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import java.io.{File, PrintWriter}
import java.util.Locale
import scala.collection.mutable.{ArrayBuffer, LinkedHashMap}

object TP6GraphX extends Serializable {
  // attribut d'un sommet : (type, identifiant métier, service, nb de fièvres, nb de mesures)
  type VA = (String, String, String, Int, Long)
  // attribut d'une arête : (type de relation, poids)
  type EA = (String, Double)

  def ecrire(chemin: String, lignes: Seq[String]): Unit = {
    val f = new File(chemin)
    f.getParentFile.mkdirs()
    val w = new PrintWriter(f, "UTF-8")
    try lignes.foreach(l => w.println(l)) finally w.close()
  }

  def titre(t: String): Unit = println("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78)

  def nb(x: Double, d: Int): String = String.format(Locale.ROOT, "%." + d + "f", java.lang.Double.valueOf(x))

  def js(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

  def run(): Unit = {
    val spark = SparkSession.builder.getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    val home = System.getProperty("user.home")
    val GR = home + "/tp6/travail/graphe"
    val RES = home + "/tp6/travail/resultats/graphe"
    val temps = LinkedHashMap[String, Double]()
    val bilan = LinkedHashMap[String, String]()      // valeurs déjà au format JSON
    val t00 = System.nanoTime()
    def depuis(t0: Long): Double = (System.nanoTime() - t0) / 1e9
    titre("TP6 - GraphX | Spark " + org.apache.spark.SPARK_VERSION + " | master " + sc.master)

    // ------------------------------------------------------------------ chargement
    var t0 = System.nanoTime()
    val schemaS = StructType(Seq(StructField("id", LongType), StructField("type", StringType), StructField("cle", StringType),
      StructField("service", StringType), StructField("age", IntegerType), StructField("sexe", StringType),
      StructField("nb_mesures", LongType), StructField("pct_alerte", DoubleType), StructField("nb_fievre", LongType),
      StructField("nb_patients", LongType), StructField("debut", StringType), StructField("fin", StringType)))
    val schemaA = StructType(Seq(StructField("src", LongType), StructField("dst", LongType), StructField("type", StringType),
      StructField("poids", DoubleType), StructField("debut", StringType), StructField("fin", StringType)))
    val dfS = spark.read.option("header", "true").schema(schemaS).csv("file://" + GR + "/sommets.csv")
    val dfA = spark.read.option("header", "true").schema(schemaA).csv("file://" + GR + "/aretes.csv")
    val sommets: RDD[(VertexId, VA)] = dfS.rdd.map { r =>
      (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3),
        if (r.isNullAt(8)) 0 else r.getLong(8).toInt, if (r.isNullAt(6)) 0L else r.getLong(6)))
    }.cache()
    val aretes: RDD[Edge[EA]] = dfA.rdd.map(r => Edge(r.getLong(0), r.getLong(1), (r.getString(2), r.getDouble(3)))).cache()
    val defaut: VA = ("inconnu", "?", "?", 0, 0L)
    val g: Graph[VA, EA] = Graph(sommets, aretes, defaut).cache()

    // ------------------------------------------------------------------ A. contrôle
    titre("A. Contrôle du graphe")
    val nS = sommets.count()
    val nA = aretes.count()
    val nIds = sommets.map(_._1).distinct().count()
    val nGV = g.numVertices
    val nGE = g.numEdges
    val orphelins = g.vertices.filter(_._2._1 == "inconnu").count()
    val doublonsA = aretes.map(e => ((e.srcId, e.dstId, e.attr._1), 1)).reduceByKey(_ + _).filter(_._2 > 1).count()
    val parTypeS = sommets.map(v => (v._2._1, 1L)).reduceByKey(_ + _).collect().sortBy(_._1)
    val parTypeA = aretes.map(e => (e.attr._1, 1L)).reduceByKey(_ + _).collect().sortBy(_._1)
    temps("chargement_et_controle_s") = depuis(t0)
    println("Sommets lus : " + nS + " | dans le graphe : " + nGV + " | identifiants distincts : " + nIds)
    println("Arêtes lues : " + nA + " | dans le graphe : " + nGE + " | en double : " + doublonsA + " | sommets créés par une arête orpheline : " + orphelins)
    println("Sommets par type : " + parTypeS.map(x => x._1 + "=" + x._2).mkString(", "))
    println("Arêtes par type  : " + parTypeA.map(x => x._1 + "=" + x._2).mkString(", "))
    val ctrl = LinkedHashMap[String, Boolean](
      "au_moins_500_sommets" -> (nS >= 500), "au_moins_2000_aretes" -> (nA >= 2000),
      "identifiants_uniques" -> (nIds == nS), "aucune_arete_orpheline" -> (orphelins == 0 && nGV == nS),
      "aucune_arete_en_double" -> (doublonsA == 0))
    ctrl.foreach { case (k, v) => println((if (v) "[OK ] " else "[KO ] ") + k) }
    bilan("sommets") = nS.toString
    bilan("aretes") = nA.toString
    bilan("sommets_par_type") = parTypeS.map(x => js(x._1) + ": " + x._2).mkString("{", ", ", "}")
    bilan("aretes_par_type") = parTypeA.map(x => js(x._1) + ": " + x._2).mkString("{", ", ", "}")
    val noms = sommets.collectAsMap()            // petit volume (quelques milliers de sommets) : table de libellés côté pilote

    // ------------------------------------------------------------------ B. structure
    titre("B. Structure : degrés par type, aggregateMessages, composantes du graphe complet")
    t0 = System.nanoTime()
    val degType = g.outerJoinVertices(g.degrees)((id, a, d) => (a._1, d.getOrElse(0))).vertices
      .map { case (_, (t, d)) => (t, (d.toLong, d, d, 1L)) }
      .reduceByKey((x, y) => (x._1 + y._1, math.min(x._2, y._2), math.max(x._3, y._3), x._4 + y._4))
      .collect().sortBy(_._1)
    val lignesDeg = ArrayBuffer("type,sommets,degre_min,degre_moyen,degre_max")
    degType.foreach { case (t, (s, mn, mx, n)) =>
      println(f"   $t%-10s sommets $n%5d | degré min $mn%4d | moyen ${nb(s.toDouble / n, 2)}%7s | max $mx%5d")
      lignesDeg += t + "," + n + "," + mn + "," + nb(s.toDouble / n, 2) + "," + mx
    }
    ecrire(RES + "/B_degres_par_type.csv", lignesDeg.toSeq)
    // aggregateMessages : chaque arête SURVEILLE_PAR envoie 1 au moniteur ; chaque SEJOURNE_DANS envoie les fièvres du patient à sa chambre
    val patientsParMoniteur = g.aggregateMessages[Int](ctx => if (ctx.attr._1 == "SURVEILLE_PAR") ctx.sendToDst(1), _ + _)
    val fievreParChambre = g.aggregateMessages[(Int, Int, Int)](ctx =>
      if (ctx.attr._1 == "SEJOURNE_DANS") ctx.sendToDst((ctx.srcAttr._4, if (ctx.srcAttr._4 > 0) 1 else 0, 1)),
      (x, y) => (x._1 + y._1, x._2 + y._2, x._3 + y._3))
    val topMon = patientsParMoniteur.collect().sortBy(x => (-x._2, x._1)).take(5)
    println("Moniteurs ayant surveillé le plus de patients : " + topMon.map(x => noms(x._1)._2 + "=" + x._2).mkString(", "))
    val topCh = fievreParChambre.collect().sortBy(x => (-x._2._1, x._1)).take(5)
    println("Chambres avec le plus de mesures fébriles (fièvres ; patients fébriles / patients) :")
    val lignesCh = ArrayBuffer("chambre,service,mesures_febriles,patients_febriles,patients")
    topCh.foreach { case (id, (f, pf, p)) =>
      println("   " + noms(id)._2 + " (" + noms(id)._3 + ") : " + f + " ; " + pf + " / " + p)
      lignesCh += noms(id)._2 + "," + noms(id)._3 + "," + f + "," + pf + "," + p
    }
    ecrire(RES + "/B_chambres_febriles.csv", lignesCh.toSeq)
    val ccTout = g.connectedComponents().vertices
    val nbCompTout = ccTout.map(_._2).distinct().count()
    val servicesParComp = ccTout.join(sommets).map { case (_, (c, a)) => (c, a._3) }.distinct().map(x => (x._1, 1)).reduceByKey(_ + _)
      .map(_._2).collect()
    println("Composantes connexes du graphe complet : " + nbCompTout + " (services par composante : " + servicesParComp.distinct.mkString(",") +
      ") -> aucun patient, chambre ou moniteur n'est partagé entre deux services")
    temps("structure_s") = depuis(t0)
    bilan("composantes_graphe_complet") = nbCompTout.toString
    bilan("degres_par_type") = degType.map { case (t, (s, mn, mx, n)) =>
      js(t) + ": {\"min\": " + mn + ", \"moyen\": " + nb(s.toDouble / n, 2) + ", \"max\": " + mx + "}" }.mkString("{", ", ", "}")

    // ------------------------------------------------------------------ C. sous-graphe CONTACT
    titre("C. Connectivité du sous-graphe CONTACT (cohabitation >= 6 h dans la même chambre)")
    t0 = System.nanoTime()
    val contact = g.subgraph(epred = t => t.attr._1 == "CONTACT", vpred = (id, a) => a._1 == "patient").cache()
    val nPat = contact.numVertices
    val nCt = contact.numEdges
    val cc = contact.connectedComponents().vertices.cache()      // (patient, plus petit identifiant de sa composante)
    val tailles = cc.map { case (_, c) => (c, 1) }.reduceByKey(_ + _).cache()
    val nbComp = tailles.count()
    val isoles = tailles.filter(_._2 == 1).count()
    val tailleMap = tailles.collectAsMap()
    val compDe = cc.collectAsMap()
    val distrib = tailles.map { case (_, t) =>
      val c = if (t == 1) "1 (isolé)" else if (t <= 5) "2-5" else if (t <= 10) "6-10" else if (t <= 20) "11-20" else if (t <= 30) "21-30" else "31 et plus"
      (c, 1) }.reduceByKey(_ + _).collect().sortBy(x => x._1.takeWhile(_.isDigit).toInt)
    val chambreDe = g.triplets.filter(t => t.attr._1 == "SEJOURNE_DANS").map(t => (t.srcId, t.dstAttr._2)).collectAsMap()
    println("Patients : " + nPat + " | arêtes CONTACT : " + nCt + " | degré moyen " + nb(2.0 * nCt / nPat, 2))
    println("Composantes connexes : " + nbComp + " dont " + isoles + " patients isolés (aucun contact)")
    println("Répartition des tailles : " + distrib.map(x => x._1 + " -> " + x._2).mkString(" | "))
    val top5 = tailles.collect().sortBy(x => (-x._2, x._1)).take(5)
    val lignesCC = ArrayBuffer("composante,taille,chambre,service,patient_representant")
    println("Plus grands groupes d'exposition :")
    top5.foreach { case (c, t) =>
      println("   groupe " + noms(c)._2 + " : " + t + " patients, chambre " + chambreDe.getOrElse(c, "?") + " (" + noms(c)._3 + ")")
      lignesCC += s"$c,$t" + "," + "," + chambreDe.getOrElse(c, "?") + "," + noms(c)._3 + "," + noms(c)._2
    }
    val multiChambre = cc.map { case (p, c) => (c, chambreDe.getOrElse(p, "?")) }.distinct().map(x => (x._1, 1)).reduceByKey(_ + _)
      .filter(_._2 > 1).count()
    println("Composantes qui s'étendent sur plusieurs chambres : " + multiChambre + " (attendu 0 : le contact est défini dans une chambre)")
    ecrire(RES + "/C_composantes_contact_top.csv", lignesCC.toSeq)
    ecrire(RES + "/C_composantes_contact_toutes.csv", Seq("composante,taille,chambre") ++
      tailles.collect().sortBy(x => (-x._2, x._1)).map(x => s"${x._1},${x._2}," + chambreDe.getOrElse(x._1, "?")).toSeq)
    val triangles = contact.triangleCount().vertices.map(_._2.toLong).reduce(_ + _) / 3
    val triplesConnexes = contact.degrees.map { case (_, d) => d.toLong * (d - 1) / 2 }.reduce(_ + _)
    val coefReg = 3.0 * triangles / triplesConnexes
    println("Triangles : " + triangles + " | coefficient de regroupement global : " + nb(coefReg, 3) +
      " (proche de 1 : les patients d'une même chambre se côtoient tous entre eux)")
    temps("composantes_contact_s") = depuis(t0)
    bilan("contact") = "{\"patients\": " + nPat + ", \"aretes\": " + nCt + ", \"composantes\": " + nbComp + ", \"isoles\": " + isoles +
      ", \"plus_grande\": " + top5.head._2 + ", \"triangles\": " + triangles + ", \"coefficient_regroupement\": " + nb(coefReg, 4) +
      ", \"composantes_multi_chambres\": " + multiChambre + "}"

    // ------------------------------------------------------------------ D. PageRank
    titre("D. Importance : PageRank sur le sous-graphe CONTACT symétrique")
    t0 = System.nanoTime()
    // CONTACT est symétrique : on ajoute l'arête inverse, sinon PageRank favoriserait artificiellement les identifiants élevés
    val sym = Graph(contact.vertices, contact.edges.flatMap(e => Seq(Edge(e.srcId, e.dstId, e.attr), Edge(e.dstId, e.srcId, e.attr))), defaut).cache()
    val TOL = 0.0001
    val RESET = 0.15
    val pr = sym.pageRank(TOL, RESET).vertices.cache()
    val sommeRang = pr.map(_._2).reduce(_ + _)
    val degDe = contact.degrees.collectAsMap()
    temps("pagerank_s") = depuis(t0)
    println("Paramètres : resetProb = " + RESET + " (facteur d'amortissement 0,85, valeur de référence), tolérance = " + TOL +
      " (arrêt quand plus aucun rang ne varie de plus de 1e-4) ; somme des rangs " + nb(sommeRang, 1) + " pour " + nPat + " patients")
    val top10 = pr.collect().sortBy(x => (-x._2, x._1)).take(10)
    val lignesPR = ArrayBuffer("rang,patient,service,chambre,pagerank,degre_contact,taille_groupe,nb_fievre")
    println("   #  patient     service            chambre   PageRank  degré  groupe  fièvres")
    top10.zipWithIndex.foreach { case ((id, r), i) =>
      val a = noms(id)
      val d = degDe.getOrElse(id, 0)
      val t = tailleMap.getOrElse(compDe(id), 1)
      println(f"  ${i + 1}%2d  ${a._2}%-10s  ${a._3}%-17s  ${chambreDe.getOrElse(id, "?")}%-8s  ${nb(r, 3)}%8s  $d%5d  $t%6d  ${a._4}%7d")
      lignesPR += s"${i + 1}," + a._2 + "," + a._3 + "," + chambreDe.getOrElse(id, "?") + "," + nb(r, 4) + "," + d + "," + t + "," + a._4
    }
    ecrire(RES + "/D_pagerank_top10.csv", lignesPR.toSeq)
    ecrire(RES + "/D_pagerank_tous.csv", Seq("patient_id,cle,pagerank,degre_contact") ++
      pr.collect().sortBy(x => (-x._2, x._1)).map { case (id, r) => s"$id," + noms(id)._2 + "," + nb(r, 5) + "," + degDe.getOrElse(id, 0) }.toSeq)
    // PageRank et degré : corrélation de Pearson (le rang n'est pas une simple copie du degré)
    val pts = pr.collect().map { case (id, r) => (degDe.getOrElse(id, 0).toDouble, r) }
    val moyX = pts.map(_._1).sum / pts.length
    val moyY = pts.map(_._2).sum / pts.length
    val cov = pts.map(p => (p._1 - moyX) * (p._2 - moyY)).sum
    val corr = cov / math.sqrt(pts.map(p => math.pow(p._1 - moyX, 2)).sum * pts.map(p => math.pow(p._2 - moyY, 2)).sum)
    val maxDeg = degDe.values.max
    val idMaxDeg = degDe.filter(_._2 == maxDeg).keys.min
    val rangDuMaxDeg = top10.indexWhere(_._1 == idMaxDeg)
    println("Corrélation degré / PageRank : " + nb(corr, 3) + " ; patient au plus fort degré : " + noms(idMaxDeg)._2 + " (" + maxDeg +
      " contacts, PageRank " + nb(pr.lookup(idMaxDeg).head, 3) + (if (rangDuMaxDeg < 0) ", hors du top 10" else ", rang " + (rangDuMaxDeg + 1)) + ")")
    bilan("pagerank") = "{\"reset_prob\": " + RESET + ", \"tolerance\": " + TOL + ", \"correlation_degre\": " + nb(corr, 4) +
      ", \"top10\": [" + top10.map { case (id, r) => "{\"patient\": " + js(noms(id)._2) + ", \"rang\": " + nb(r, 4) + "}" }.mkString(", ") + "]}"

    // ------------------------------------------------------------------ E. traçage
    titre("E. Traçage : contacts du cas index et patients du moniteur défaillant")
    t0 = System.nanoTime()
    val patients = sommets.filter(_._2._1 == "patient").collect()
    val index = patients.maxBy(v => (v._2._4, -v._1))
    val idx = index._1
    println("Cas index (le plus de mesures fébriles) : " + index._2._2 + " | " + index._2._3 + " | chambre " + chambreDe.getOrElse(idx, "?") +
      " | " + index._2._4 + " mesures avec fièvre sur " + index._2._5)
    val sp = ShortestPaths.run(sym, Seq(idx)).vertices
    val dist = sp.flatMap { case (id, m) => m.get(idx).map(d => (id, d)) }.cache()
    val parDist = dist.map(x => (x._2, 1)).reduceByKey(_ + _).collect().sortBy(_._1)
    println("Patients atteignables par distance (nombre de cohabitations successives) : " +
      parDist.map(x => "d=" + x._1 + " -> " + x._2).mkString(" | "))
    val directs = contact.triplets.filter(t => t.srcId == idx || t.dstId == idx)
      .map(t => if (t.srcId == idx) (t.dstAttr._2, t.attr._2, t.dstAttr._4) else (t.srcAttr._2, t.attr._2, t.srcAttr._4))
      .collect().sortBy(x => -x._2)
    println("Contacts directs à dépister en priorité (recouvrement en heures, fièvres) :")
    directs.foreach(d => println("   " + d._1 + " : " + nb(d._2, 1) + " h ; " + d._3 + " fièvre(s)"))
    val lignesEx = ArrayBuffer("patient,distance")
    dist.collect().sortBy(x => (x._2, x._1)).foreach(x => lignesEx += noms(x._1)._2 + "," + x._2)
    ecrire(RES + "/E_exposition_cas_index.csv", lignesEx.toSeq)
    // moniteur défaillant : les patients reliés à MON-PNE-07 par SURVEILLE_PAR doivent faire contrôler leur SpO2
    val defaillant = "MON-PNE-07"
    val surv = g.triplets.filter(t => t.attr._1 == "SURVEILLE_PAR" && t.dstAttr._2 == defaillant)
      .map(t => (t.srcAttr._2, t.attr._2.toLong)).collect().sortBy(_._1)
    println("Patients surveillés par " + defaillant + " : " + surv.length + " (" + surv.map(_._2).sum + " mesures à revoir) ; ex. " +
      surv.take(5).map(_._1).mkString(", "))
    val survIds = g.triplets.filter(t => t.attr._1 == "SURVEILLE_PAR" && t.dstAttr._2 == defaillant).map(_.srcId).collect().toSet
    val compTouchees = survIds.map(p => compDe(p)).size
    println("Ces patients appartiennent à " + compTouchees + " groupe(s) de contact")
    ecrire(RES + "/E_patients_" + defaillant + ".csv", Seq("patient,mesures_par_ce_moniteur") ++ surv.map(x => x._1 + "," + x._2).toSeq)
    temps("tracage_s") = depuis(t0)
    bilan("cas_index") = "{\"patient\": " + js(index._2._2) + ", \"service\": " + js(index._2._3) + ", \"fievres\": " + index._2._4 +
      ", \"contacts_directs\": " + directs.length + ", \"par_distance\": " + parDist.map(x => js(x._1.toString) + ": " + x._2).mkString("{", ", ", "}") + "}"
    bilan("moniteur_defaillant") = "{\"moniteur\": " + js(defaillant) + ", \"patients\": " + surv.length + ", \"mesures\": " + surv.map(_._2).sum +
      ", \"groupes_de_contact\": " + compTouchees + "}"

    // ------------------------------------------------------------------ F. une ligne par patient (projet final)
    // Ce fichier est réindexé dans Elasticsearch (index sante-graphe-patients) pour être exploité dans Kibana.
    val moniteurDe = g.triplets.filter(t => t.attr._1 == "SURVEILLE_PAR").map(t => (t.srcId, t.dstAttr._2)).collectAsMap()
    val recouvrement = directs.map(d => (d._1, d._2)).toMap
    val distDe = dist.collectAsMap()
    val prDe = pr.collectAsMap()
    val lignesF = ArrayBuffer("patient_id,service,chambre,moniteur,groupe,taille_groupe,pagerank,degre_contact," +
      "distance_cas_index,recouvrement_h,nb_fievre")
    patients.sortBy(_._1).foreach { case (id, a) =>
      val c = compDe.getOrElse(id, id)
      lignesF += a._2 + "," + a._3 + "," + chambreDe.getOrElse(id, "") + "," + moniteurDe.getOrElse(id, "") + "," +
        noms.get(c).map(_._2).getOrElse("") + "," + tailleMap.getOrElse(c, 1) + "," + nb(prDe.getOrElse(id, 0.0), 5) + "," +
        degDe.getOrElse(id, 0) + "," + distDe.get(id).map(_.toString).getOrElse("") + "," +
        recouvrement.get(a._2).map(h => nb(h, 1)).getOrElse("") + "," + a._4
    }
    ecrire(RES + "/F_patients.csv", lignesF.toSeq)
    println("Fichier par patient (réindexé dans Elasticsearch) : " + (lignesF.length - 1) + " patients -> " + RES + "/F_patients.csv")

    // ------------------------------------------------------------------ bilan
    temps("total_s") = depuis(t00)
    titre("Bilan")
    ctrl.foreach { case (k, v) => println((if (v) "[OK ] " else "[KO ] ") + k) }
    println("Durées (s) : " + temps.map(x => x._1 + "=" + nb(x._2, 1)).mkString(", "))
    bilan("controles") = ctrl.map(x => js(x._1) + ": " + x._2).mkString("{", ", ", "}")
    bilan("durees_s") = temps.map(x => js(x._1) + ": " + nb(x._2, 2)).mkString("{", ", ", "}")
    bilan("spark") = js(org.apache.spark.SPARK_VERSION)
    ecrire(RES + "/bilan_graphx.json", Seq(bilan.map(x => "  " + js(x._1) + ": " + x._2).mkString("{\n", ",\n", "\n}")))
    println("Résultats : " + RES)
  }
}

try { TP6GraphX.run() } catch { case e: Throwable => e.printStackTrace(); System.exit(1) }
System.exit(0)
