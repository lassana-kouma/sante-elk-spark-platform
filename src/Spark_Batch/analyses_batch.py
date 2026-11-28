# -*- coding: utf-8 -*-
"""
TP6 - Composante 1 : traitements BATCH sur les données historiques (SOMDA / KOUMA)

Entrée  : ~/tp6/travail/historique/mesures_50k.jsonl (47 600 mesures valides issues du pipeline
          Logstash du TP5) et rejets_50k.jsonl (2 400 rejets qualité)
Sorties : ~/tp6/travail/resultats/batch/ (CSV et JSON de chaque analyse)
          ~/tp6/travail/parquet/historique (Parquet partitionné par service, utilisé par le graphe)

Analyse A1 - agrégation métier : profil clinique de chaque service
Analyse A2 - analyse temporelle : évolution journalière et horaire, épisodes d'alerte par patient
Analyse A3 - qualité et anomalies : rejets à la source, complétude, moniteur au biais anormal

  spark-submit --master "local[*]" --py-files ~/tp6/spark/commun.py ~/tp6/batch/analyses_batch.py
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.expanduser("~/tp6/spark"))
from pyspark.sql import Window, functions as F  # noqa: E402

from commun import SCHEMA_MESURES, SCHEMA_REJETS, en_timestamp, session, titre  # noqa: E402

TRAVAIL = os.path.expanduser("~/tp6/travail")
HIST = f"{TRAVAIL}/historique"
OUT = f"{TRAVAIL}/resultats/batch"
URI = lambda p: "file://" + p  # noqa: E731


def ecrire(df, nom):
    """Résultat d'analyse -> un fichier CSV lisible (petit volume : une seule partition)."""
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(URI(f"{OUT}/{nom}"))


def main():
    t0 = time.time()
    spark = session("TP6-batch")
    os.makedirs(OUT, exist_ok=True)
    titre(f"Spark {spark.version} | master {spark.sparkContext.master} | parallélisme {spark.sparkContext.defaultParallelism}")
    with open(f"{HIST}/manifeste_50k.json", encoding="utf-8") as f:
        man = json.load(f)

    mes = (spark.read.schema(SCHEMA_MESURES).json(URI(f"{HIST}/mesures_50k.jsonl"))
           .withColumn("horodatage", en_timestamp("horodatage"))
           .withColumn("jour", F.to_date("horodatage"))
           .withColumn("heure", F.hour("horodatage"))
           .withColumn("en_alerte", (F.col("nb_alertes") > 0).cast("int"))
           .cache())
    rej = spark.read.schema(SCHEMA_REJETS).json(URI(f"{HIST}/rejets_50k.jsonl")).cache()
    n_mes, n_rej = mes.count(), rej.count()
    print(f"Données historiques : {n_mes} mesures valides (attendu {man['resultats_attendus_ingestion']['documents_indexes']}), "
          f"{n_rej} rejets (attendu {man['resultats_attendus_ingestion']['rejets_qualite']}), "
          f"{mes.select('patient_id').distinct().count()} patients, {len(mes.columns)} colonnes")
    mes.write.mode("overwrite").partitionBy("service").parquet(URI(f"{TRAVAIL}/parquet/historique"))
    bilan = {"mesures": n_mes, "rejets": n_rej}

    # ------------------------------------------------------------------ A1
    titre("A1 - Agrégation métier : profil clinique par service")
    a1 = (mes.groupBy("service").agg(
        F.count("*").alias("mesures"), F.countDistinct("patient_id").alias("patients"),
        F.round(F.count("*") / F.countDistinct("patient_id"), 1).alias("mesures_par_patient"),
        F.round(F.avg("frequence_cardiaque"), 1).alias("fc_moy"),
        F.round(F.avg("spo2"), 1).alias("spo2_moy"),
        F.expr("percentile_approx(spo2, 0.05)").alias("spo2_p5"),
        F.round(F.avg("tension_systolique"), 1).alias("tas_moy"),
        F.round(F.avg("temperature"), 2).alias("temp_moy"),
        F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"),
        F.sum((F.col("niveau_gravite") == "critique").cast("int")).alias("critiques"),
        F.round(100 * F.avg(F.col("sous_oxygene").cast("int")), 1).alias("pct_sous_o2"))
        .orderBy(F.desc("pct_alerte")))
    a1.show(truncate=False)
    alertes = (mes.select("service", F.explode("alertes").alias("alerte")).groupBy("alerte").pivot("service").count()
               .na.fill(0).orderBy("alerte"))
    alertes.show(truncate=False)
    ecrire(a1, "A1_profil_services")
    ecrire(alertes, "A1_alertes_par_type_et_service")
    bilan["A1"] = [r.asDict() for r in a1.collect()]

    # ------------------------------------------------------------------ A2
    titre("A2 - Analyse temporelle : évolution par jour, par heure, épisodes d'alerte")
    par_jour = (mes.groupBy("jour").agg(F.count("*").alias("mesures"), F.sum("en_alerte").alias("alertes"),
                                        F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"),
                                        F.countDistinct("patient_id").alias("patients_suivis"))
                .orderBy("jour"))
    par_jour.show(truncate=False)
    par_heure = (mes.withColumn("tranche", F.concat(F.lpad((F.floor(F.col("heure") / 4) * 4).cast("string"), 2, "0"),
                                                   F.lit("h-"), F.lpad((F.floor(F.col("heure") / 4) * 4 + 4).cast("string"), 2, "0"), F.lit("h")))
                 .groupBy("tranche").agg(F.count("*").alias("mesures"), F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"))
                 .orderBy("tranche"))
    par_heure.show(truncate=False)
    # Épisodes : suite de mesures consécutives en alerte pour un même patient (fonctions de fenêtrage)
    w = Window.partitionBy("patient_id").orderBy("horodatage")
    ep = (mes.select("patient_id", "service", "horodatage", "en_alerte")
          .withColumn("prec", F.lag("en_alerte", 1, 0).over(w))
          .withColumn("debut_episode", ((F.col("en_alerte") == 1) & (F.col("prec") == 0)).cast("int"))
          .withColumn("num_episode", F.sum("debut_episode").over(w.rowsBetween(Window.unboundedPreceding, 0)))
          .filter("en_alerte = 1")
          .groupBy("patient_id", "service", "num_episode")
          .agg(F.min("horodatage").alias("debut"), F.max("horodatage").alias("fin"), F.count("*").alias("mesures")))
    ep = ep.withColumn("duree_h", F.round((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 3600, 1)).cache()
    episodes = (ep.groupBy("service").agg(F.count("*").alias("episodes"),
                                          F.countDistinct("patient_id").alias("patients_concernes"),
                                          F.round(F.avg("mesures"), 2).alias("mesures_par_episode"),
                                          F.max("mesures").alias("episode_le_plus_long"),
                                          F.round(F.avg("duree_h"), 1).alias("duree_moy_h"))
                .orderBy(F.desc("episodes")))
    episodes.show(truncate=False)
    longs = ep.orderBy(F.desc("mesures"), "patient_id").limit(5)
    longs.show(truncate=False)
    ecrire(par_jour, "A2_evolution_par_jour")
    ecrire(par_heure, "A2_alertes_par_tranche_horaire")
    ecrire(episodes, "A2_episodes_par_service")
    ecrire(longs, "A2_episodes_les_plus_longs")
    bilan["A2"] = {"par_jour": [{k: str(v) for k, v in r.asDict().items()} for r in par_jour.collect()],
                   "episodes": [r.asDict() for r in episodes.collect()]}

    # ------------------------------------------------------------------ A3
    titre("A3 - Qualité des données et détection d'anomalies")
    cat = (rej.select(F.explode("categorie_anomalie").alias("categorie")).groupBy("categorie").count()
           .orderBy("categorie"))
    cat.show(truncate=False)
    motifs = (rej.select(F.explode("motifs_rejet").alias("motif")).groupBy("motif").count()
              .orderBy(F.desc("count")).limit(12))
    motifs.show(truncate=False)
    total = n_mes + n_rej
    taux_rejet = round(100 * n_rej / total, 2)
    completude = mes.select([F.round(100 * F.avg(F.col(c).isNotNull().cast("int")), 2).alias(c)
                             for c in ["frequence_respiratoire", "commentaire_soignant", "temperature", "spo2"]])
    completude.show(truncate=False)
    corr = mes.select(F.explode("corrections").alias("correction")).groupBy("correction").count().orderBy(F.desc("count"))
    corr.show(truncate=False)
    # Détection d'anomalie : SpO2 moyenne de chaque moniteur comparée à celle des AUTRES moniteurs du
    # même service (moyenne et écart-type « leave-one-out », sinon le moniteur fautif gonfle lui-même
    # l'écart-type). Règle : écart <= -2 points de SpO2 (précision d'un oxymètre : +/- 2 %) ET z <= -3.
    mon = mes.groupBy("service", "dispositif_id").agg(F.count("*").alias("mesures"),
                                                      F.avg("spo2").alias("spo2_moy"),
                                                      F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"))
    ws = Window.partitionBy("service")
    n, s1, s2 = F.count("*").over(ws), F.sum("spo2_moy").over(ws), F.sum(F.col("spo2_moy") ** 2).over(ws)
    x = F.col("spo2_moy")
    moy_autres = (s1 - x) / (n - 1)
    var_autres = ((s2 - x * x) - (n - 1) * moy_autres * moy_autres) / (n - 2)
    mon = (mon.withColumn("moy_autres", moy_autres)
              .withColumn("ecart", F.round(x - F.col("moy_autres"), 2))
              .withColumn("z", F.round((x - F.col("moy_autres")) / F.sqrt(var_autres), 2))
              .withColumn("spo2_moy", F.round("spo2_moy", 2)).withColumn("moy_autres", F.round("moy_autres", 2))
              .orderBy("z"))
    suspects = mon.filter("ecart <= -2 AND z <= -3")
    mon.show(6, truncate=False)
    print(f"Moniteurs au biais anormal (écart <= -2 points et z <= -3) : {[r['dispositif_id'] for r in suspects.collect()]} "
          f"(moniteur défaillant simulé : {man.get('moniteur_defaillant_simule')})")
    print(f"Taux de rejet à la source : {taux_rejet} % ({n_rej} / {total})")
    ecrire(cat, "A3_rejets_par_categorie")
    ecrire(motifs, "A3_rejets_par_motif")
    ecrire(corr, "A3_corrections")
    ecrire(mon, "A3_moniteurs_zscore")
    bilan["A3"] = {"taux_rejet_pct": taux_rejet, "rejets_par_categorie": {r["categorie"]: r["count"] for r in cat.collect()},
                   "suspects": [r.asDict() for r in suspects.collect()],
                   "completude_pct": completude.first().asDict()}

    # ------------------------------------------------------------------ contrôle et bilan
    att = man["resultats_attendus_ingestion"]
    controles = {
        "mesures_conformes_au_manifeste": n_mes == att["documents_indexes"],
        "rejets_conformes_au_manifeste": n_rej == att["rejets_qualite"],
        "categories_4x600": all(r["count"] == 600 for r in cat.collect()) and cat.count() == 4,
        "moniteur_defaillant_detecte": [r["dispositif_id"] for r in suspects.collect()] == [man.get("moniteur_defaillant_simule")],
        "alertes_conformes_au_manifeste": mes.filter("en_alerte = 1").count() == man["resultats_cliniques_attendus"]["mesures_en_alerte"],
    }
    bilan["controles"] = controles
    bilan["duree_s"] = round(time.time() - t0, 1)
    with open(f"{OUT}/bilan_batch.json", "w", encoding="utf-8") as f:
        json.dump(bilan, f, ensure_ascii=False, indent=2, default=str)
    titre("Bilan")
    for k, v in controles.items():
        print(f"[{'OK ' if v else 'KO '}] {k}")
    print(f"Durée totale : {bilan['duree_s']} s. Résultats : {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()
