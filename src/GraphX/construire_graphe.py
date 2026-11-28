# -*- coding: utf-8 -*-
"""
TP6 - Composante 3 (étape 1) : construction du GRAPHE à partir des données historiques (SOMDA / KOUMA)

Entrée  : ~/tp6/travail/parquet/historique (écrit par analyses_batch.py, mêmes données que le batch)
Sorties : ~/tp6/travail/graphe/sommets.csv et aretes.csv (lus par analyses_graphx.scala)
          ~/tp6/travail/resultats/graphe/bilan_construction.json

Sommets (identifiant Long déterministe dérivé de l'identifiant métier, voir spark/commun.py) :
  patient   1 000 000 + n                        attributs : âge, sexe, service, nb de mesures, % en alerte, nb de fièvres
  moniteur  2 000 000 + 100 x rang_service + lit attributs : service, nb de mesures, nb de patients
  chambre   3 000 000 + 1000 x rang_service + n° attributs : service, nb de patients
  service   4 000 000 + rang_service             attributs : nb de patients
Arêtes (orientées « du plus petit vers le plus grand » dans la hiérarchie) :
  SURVEILLE_PAR  patient  -> moniteur   poids = nb de mesures prises par ce moniteur
  SEJOURNE_DANS  patient  -> chambre    poids = durée du séjour observé (h)
  APPARTIENT_A   chambre  -> service    poids = 1
  AFFECTE_A      moniteur -> service    poids = 1
  CONTACT        patient  -> patient    deux patients de la même chambre dont les séjours se recouvrent
                                         d'au moins 6 h ; poids = durée du recouvrement (h) ; une seule
                                         arête par paire (src < dst), relation symétrique par nature
Seuil de 6 h : un contact bref (relève, transfert) n'est pas une exposition significative ; un seuil
plus bas, ou des contacts à l'échelle de l'unité, rendent le graphe presque complet (174 000 arêtes) et
donc inutilisable pour isoler des groupes d'exposition.

  spark-submit --master "local[2]" --py-files ~/tp6/spark/commun.py ~/tp6/graphe/construire_graphe.py
"""
import csv
import json
import os
import sys
import time

sys.path.insert(0, os.path.expanduser("~/tp6/spark"))
from pyspark.sql import functions as F  # noqa: E402

from commun import id_chambre, id_moniteur, id_patient, id_service, session, titre  # noqa: E402

TRAVAIL = os.path.expanduser("~/tp6/travail")
GR, RES = f"{TRAVAIL}/graphe", f"{TRAVAIL}/resultats/graphe"
SEUIL_H = 6.0
COLS_S = ["id", "type", "cle", "service", "age", "sexe", "nb_mesures", "pct_alerte", "nb_fievre", "nb_patients", "debut", "fin"]
COLS_A = ["src", "dst", "type", "poids", "debut", "fin"]


def main():
    t0 = time.time()
    os.makedirs(GR, exist_ok=True)
    os.makedirs(RES, exist_ok=True)
    spark = session("TP6-construction-graphe")
    h = spark.read.parquet("file://" + f"{TRAVAIL}/parquet/historique")
    h = h.withColumn("fievre", F.array_contains("alertes", "fievre").cast("int"))
    fmt = lambda c: F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss'Z'")  # noqa: E731

    # ------------------------------------------------------------- séjours (1 ligne par patient)
    sej = (h.groupBy("patient_id").agg(
        F.first("service").alias("service"), F.first("chambre").alias("chambre"),
        F.first("dispositif_id").alias("dispositif_id"), F.first("age").alias("age"), F.first("sexe").alias("sexe"),
        F.countDistinct("chambre").alias("nb_chambres"), F.countDistinct("dispositif_id").alias("nb_moniteurs"),
        F.count("*").alias("nb_mesures"), F.round(100 * F.avg(F.col("en_alerte")), 1).alias("pct_alerte"),
        F.sum("fievre").alias("nb_fievre"), F.min("horodatage").alias("debut"), F.max("horodatage").alias("fin"))
        .withColumn("duree_h", F.round((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 3600, 1))
        .withColumn("pid", id_patient("patient_id")).withColumn("cid", id_chambre("chambre"))
        .withColumn("mid", id_moniteur("dispositif_id")).withColumn("sid", id_service("service"))
        .cache())
    mult = sej.filter("nb_chambres > 1 OR nb_moniteurs > 1").count()

    # ------------------------------------------------------------- sommets
    v_pat = sej.select(F.col("pid").alias("id"), F.lit("patient").alias("type"), F.col("patient_id").alias("cle"), "service",
                       "age", "sexe", "nb_mesures", "pct_alerte", "nb_fievre", F.lit(None).cast("long").alias("nb_patients"),
                       fmt("debut").alias("debut"), fmt("fin").alias("fin"))
    vide = lambda: [F.lit(None).cast("int").alias("age"), F.lit(None).cast("string").alias("sexe")]  # noqa: E731
    v_mon = (h.groupBy("dispositif_id", "service").agg(F.count("*").alias("nb_mesures"), F.countDistinct("patient_id").alias("nb_patients"))
             .select(id_moniteur("dispositif_id").alias("id"), F.lit("moniteur").alias("type"), F.col("dispositif_id").alias("cle"),
                     "service", *vide(), "nb_mesures", F.lit(None).cast("double").alias("pct_alerte"),
                     F.lit(None).cast("long").alias("nb_fievre"), "nb_patients", F.lit(None).cast("string").alias("debut"),
                     F.lit(None).cast("string").alias("fin")))
    v_ch = (sej.groupBy("chambre", "service").agg(F.count("*").alias("nb_patients"), F.sum("nb_mesures").alias("nb_mesures"))
            .select(id_chambre("chambre").alias("id"), F.lit("chambre").alias("type"), F.col("chambre").alias("cle"), "service",
                    *vide(), "nb_mesures", F.lit(None).cast("double").alias("pct_alerte"), F.lit(None).cast("long").alias("nb_fievre"),
                    "nb_patients", F.lit(None).cast("string").alias("debut"), F.lit(None).cast("string").alias("fin")))
    v_srv = (sej.groupBy("service").agg(F.count("*").alias("nb_patients"), F.sum("nb_mesures").alias("nb_mesures"))
             .select(id_service("service").alias("id"), F.lit("service").alias("type"), F.col("service").alias("cle"), "service",
                     *vide(), "nb_mesures", F.lit(None).cast("double").alias("pct_alerte"), F.lit(None).cast("long").alias("nb_fievre"),
                     "nb_patients", F.lit(None).cast("string").alias("debut"), F.lit(None).cast("string").alias("fin")))
    sommets = v_pat.unionByName(v_mon).unionByName(v_ch).unionByName(v_srv)

    # ------------------------------------------------------------- arêtes
    nul = F.lit(None).cast("string")
    e_surv = (h.groupBy("patient_id", "dispositif_id").agg(F.count("*").alias("poids"), F.min("horodatage").alias("d"), F.max("horodatage").alias("f"))
              .select(id_patient("patient_id").alias("src"), id_moniteur("dispositif_id").alias("dst"), F.lit("SURVEILLE_PAR").alias("type"),
                      F.col("poids").cast("double").alias("poids"), fmt("d").alias("debut"), fmt("f").alias("fin")))
    e_sej = sej.select(F.col("pid").alias("src"), F.col("cid").alias("dst"), F.lit("SEJOURNE_DANS").alias("type"),
                       F.col("duree_h").cast("double").alias("poids"), fmt("debut").alias("debut"), fmt("fin").alias("fin"))
    e_ch = sej.select("cid", "sid").distinct().select(F.col("cid").alias("src"), F.col("sid").alias("dst"), F.lit("APPARTIENT_A").alias("type"),
                                                      F.lit(1.0).alias("poids"), nul.alias("debut"), nul.alias("fin"))
    e_mon = sej.select("mid", "sid").distinct().select(F.col("mid").alias("src"), F.col("sid").alias("dst"), F.lit("AFFECTE_A").alias("type"),
                                                       F.lit(1.0).alias("poids"), nul.alias("debut"), nul.alias("fin"))
    a = sej.select("pid", "chambre", F.col("debut").alias("da"), F.col("fin").alias("fa"))
    b = sej.select(F.col("pid").alias("pid_b"), F.col("chambre").alias("ch_b"), F.col("debut").alias("db"), F.col("fin").alias("fb"))
    e_ct = (a.join(b, F.expr("chambre = ch_b AND pid < pid_b"))
            .withColumn("d", F.greatest("da", "db")).withColumn("f", F.least("fa", "fb"))
            .withColumn("poids", F.round((F.unix_timestamp("f") - F.unix_timestamp("d")) / 3600, 1))
            .filter(F.col("poids") >= SEUIL_H)
            .select(F.col("pid").alias("src"), F.col("pid_b").alias("dst"), F.lit("CONTACT").alias("type"),
                    F.col("poids").cast("double"), fmt("d").alias("debut"), fmt("f").alias("fin")))
    aretes = e_surv.unionByName(e_sej).unionByName(e_ch).unionByName(e_mon).unionByName(e_ct)

    # ------------------------------------------------------------- écriture (petit volume : CSV unique, ordre stable)
    S = [r.asDict() for r in sommets.orderBy("id").collect()]
    A = [r.asDict() for r in aretes.orderBy("type", "src", "dst").collect()]
    for nom, lignes, cols in (("sommets", S, COLS_S), ("aretes", A, COLS_A)):
        with open(f"{GR}/{nom}.csv", "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(lignes)
    sommets.write.mode("overwrite").parquet("file://" + f"{GR}/parquet/sommets")
    aretes.write.mode("overwrite").parquet("file://" + f"{GR}/parquet/aretes")

    # ------------------------------------------------------------- contrôles de cohérence
    ids = [s["id"] for s in S]
    ens = set(ids)
    par_type_s, par_type_a = {}, {}
    for s in S:
        par_type_s[s["type"]] = par_type_s.get(s["type"], 0) + 1
    for x in A:
        par_type_a[x["type"]] = par_type_a.get(x["type"], 0) + 1
    paires = {(x["src"], x["dst"], x["type"]) for x in A}
    plages = {"patient": (1000000, 2000000), "moniteur": (2000000, 3000000), "chambre": (3000000, 4000000), "service": (4000000, 5000000)}
    controles = {
        "au_moins_500_sommets": len(S) >= 500,
        "au_moins_2000_aretes": len(A) >= 2000,
        "identifiants_uniques": len(ids) == len(ens),
        "identifiants_non_nuls": all(i is not None for i in ids),
        "plages_par_type_respectees": all(s["id"] is not None and plages[s["type"]][0] < s["id"] < plages[s["type"]][1] for s in S),
        "aretes_vers_sommets_existants": all(x["src"] in ens and x["dst"] in ens for x in A),
        "aucune_arete_en_double": len(paires) == len(A),
        "contact_src_inferieur_dst": all(x["src"] < x["dst"] for x in A if x["type"] == "CONTACT"),
        "un_moniteur_et_une_chambre_par_patient": mult == 0,
        "patients_graphe_egal_batch": par_type_s.get("patient") == h.select("patient_id").distinct().count(),
    }
    titre("Graphe construit")
    print(f"Sommets : {len(S)} {par_type_s}")
    print(f"Arêtes  : {len(A)} {par_type_a}")
    ct = [x for x in A if x["type"] == "CONTACT"]
    if ct:
        p = sorted(x["poids"] for x in ct)
        print(f"Contacts (>= {SEUIL_H} h) : recouvrement médian {p[len(p) // 2]} h, max {p[-1]} h")
    print("Exemples de sommets :")
    for t in ("patient", "moniteur", "chambre", "service"):
        print("  ", next(s for s in S if s["type"] == t))
    for k, v in controles.items():
        print(f"[{'OK ' if v else 'KO '}] {k}")
    bilan = {"sommets": len(S), "aretes": len(A), "sommets_par_type": par_type_s, "aretes_par_type": par_type_a,
             "seuil_contact_h": SEUIL_H, "controles": controles, "duree_s": round(time.time() - t0, 1)}
    with open(f"{RES}/bilan_construction.json", "w", encoding="utf-8") as f:
        json.dump(bilan, f, ensure_ascii=False, indent=2)
    print(f"Fichiers : {GR}/sommets.csv, {GR}/aretes.csv | durée {bilan['duree_s']} s")
    spark.stop()


if __name__ == "__main__":
    main()
