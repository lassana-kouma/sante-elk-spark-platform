# -*- coding: utf-8 -*-
"""
TP5 (Jalon 3) - Préparation du traitement Spark : lecture, contrôle et premiers traitements
Binôme : SOMDA Mwingoum Yanis Fadel - KOUMA Lassana

Méthode d'accès retenue : export de l'alias sante-mesures en JSON Lines (tp5.py exporter),
puis lecture par Spark avec un SCHÉMA EXPLICITE (pas d'inférence) et écriture en Parquet.
Le connecteur elasticsearch-hadoop 8.19 ne prend en charge que Spark 2.x/3.x ; le support de
Spark 4 est annoncé pour une version ultérieure. Notre cluster utilise Spark 4.2.0.

Lancement sur SPARK-01 :
  spark-submit ~/tp5/verifier_spark.py --entree ~/tp5/sante_mesures.jsonl \
               --manifeste ~/tp5/manifeste_generation.json --sortie ~/tp5/resultats_spark
"""
import argparse
import json
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, StringType,
                               StructField, StructType)


def en_timestamp(col):
    """Conversion ISO 8601 -> timestamp ; valeur nulle (et non erreur) si le texte est invalide."""
    if hasattr(F, "try_to_timestamp"):
        return F.try_to_timestamp(col)
    return F.to_timestamp(col)

SERVICES = ["Cardiologie", "Gériatrie", "Médecine interne", "Pneumologie", "Réanimation", "Urgences"]
DEBUT, FIN = "2026-10-01 00:00:00", "2026-10-08 00:00:00"

# Schéma explicite : les types sont ceux du mapping sante-mesures-v2 (keyword -> String,
# short/byte -> Integer, float/scaled_float -> Double, date -> Timestamp, boolean -> Boolean)
SCHEMA = StructType([
    StructField("mesure_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("sexe", StringType()),
    StructField("age", IntegerType()),
    StructField("service", StringType()),
    StructField("chambre", StringType()),
    StructField("dispositif_id", StringType()),
    StructField("horodatage", StringType()),          # converti ensuite (voir lire())
    StructField("frequence_cardiaque", IntegerType()),
    StructField("spo2", IntegerType()),
    StructField("tension_systolique", IntegerType()),
    StructField("tension_diastolique", IntegerType()),
    StructField("pression_arterielle_moyenne", DoubleType()),
    StructField("temperature", DoubleType()),
    StructField("frequence_respiratoire", IntegerType()),
    StructField("sous_oxygene", BooleanType()),
    StructField("commentaire_soignant", StringType()),
    StructField("statut", StringType()),
    StructField("alertes", ArrayType(StringType())),
    StructField("nb_alertes", IntegerType()),
    StructField("niveau_gravite", StringType()),
    StructField("corrections", ArrayType(StringType())),
    StructField("fichier_source", StringType()),
    StructField("empreinte", StringType()),
    StructField("execution_id", StringType()),
    StructField("_corrupt_record", StringType()),     # lignes JSON illisibles (mode PERMISSIVE)
])
OBLIGATOIRES = ["mesure_id", "patient_id", "sexe", "age", "service", "chambre", "dispositif_id",
                "horodatage", "frequence_cardiaque", "spo2", "tension_systolique",
                "tension_diastolique", "temperature", "statut", "niveau_gravite"]
FACULTATIFS = ["frequence_respiratoire", "commentaire_soignant"]   # absents autorisés
# Plages de vraisemblance appliquées par le contrôle qualité de Logstash
PLAGES = {"age": (0, 120), "frequence_cardiaque": (20, 250), "spo2": (50, 100),
          "tension_systolique": (50, 260), "tension_diastolique": (20, 160),
          "temperature": (30.0, 44.0), "frequence_respiratoire": (4, 60)}


def titre(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78, flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--entree", default=os.path.expanduser("~/tp5/sante_mesures.jsonl"))
    ap.add_argument("--manifeste", default=os.path.expanduser("~/tp5/manifeste_generation.json"))
    ap.add_argument("--sortie", default=os.path.expanduser("~/tp5/resultats_spark"))
    a = ap.parse_args()

    t0 = time.time()
    spark = (SparkSession.builder.appName("TP5-verification-sante-mesures")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    titre("1. Spark fonctionne")
    print(f"Version Spark : {spark.version} | master : {sc.master} | application : {sc.applicationId}")
    print(f"Parallélisme par défaut : {sc.defaultParallelism}")

    manifeste = None
    if a.manifeste and os.path.exists(a.manifeste):
        with open(a.manifeste, encoding="utf-8") as f:
            manifeste = json.load(f)

    titre("2. Lecture avec schéma explicite")
    chemin = a.entree if "://" in a.entree else "file://" + os.path.abspath(a.entree)
    df = (spark.read.schema(SCHEMA)
          .option("mode", "PERMISSIVE")
          .option("columnNameOfCorruptRecord", "_corrupt_record")
          .json(chemin))
    df = df.cache()
    total = df.count()
    corrompues = df.filter(F.col("_corrupt_record").isNotNull()).count()
    df = (df.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
            .withColumn("horodatage_texte", F.col("horodatage"))
            .withColumn("horodatage", en_timestamp(F.col("horodatage"))))
    df.printSchema()
    print(f"Documents lus : {total} | lignes JSON illisibles : {corrompues} | partitions : {df.rdd.getNumPartitions()}")

    controles = []

    def controle(nom, ok, detail):
        controles.append({"controle": nom, "ok": bool(ok), "detail": detail})
        print(f"[{'OK ' if ok else 'KO '}] {nom} : {detail}")

    titre("3. Contrôles de qualité avant traitement")
    attendu = manifeste["resultats_attendus_ingestion"]["documents_indexes"] if manifeste else None
    n = df.count()
    controle("Nombre de documents", attendu is None or n == attendu,
             f"{n}" + (f" (attendu {attendu} d'après le manifeste)" if attendu else ""))
    controle("Lignes JSON illisibles", corrompues == 0, f"{corrompues}")
    distincts = df.select("mesure_id").distinct().count()
    controle("Unicité de mesure_id", distincts == n, f"{distincts} identifiants distincts pour {n} documents")
    nuls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in OBLIGATOIRES]).first().asDict()
    nuls = {k: v for k, v in nuls.items() if v}
    controle("Valeurs nulles (champs obligatoires)", not nuls, nuls or "aucune")
    fac = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in FACULTATIFS]).first().asDict()
    print(f"      (information) valeurs absentes autorisées : {fac}")
    hors = {}
    for c, (lo, hi) in PLAGES.items():
        k = df.filter((F.col(c) < lo) | (F.col(c) > hi)).count()
        if k:
            hors[c] = k
    controle("Valeurs hors plage de vraisemblance", not hors, hors or "aucune")
    incoh_ta = df.filter(F.col("tension_diastolique") >= F.col("tension_systolique")).count()
    controle("Tension diastolique < systolique", incoh_ta == 0, f"{incoh_ta} incohérence(s)")
    nb_al = F.when(F.col("alertes").isNull(), F.lit(0)).otherwise(F.size("alertes"))
    incoh = df.filter(F.coalesce(F.col("nb_alertes"), F.lit(0)) != nb_al).count()
    controle("Cohérence nb_alertes / alertes", incoh == 0, f"{incoh} incohérence(s)")
    incoh_statut = df.filter(((F.col("statut") == "alerte") & (nb_al == 0)) |
                             ((F.col("statut") != "alerte") & (nb_al > 0))).count()
    controle("Cohérence statut / alertes", incoh_statut == 0, f"{incoh_statut} incohérence(s)")
    services = sorted(r[0] for r in df.select("service").distinct().collect())
    controle("Référentiel des services (6)", services == sorted(SERVICES), services)
    bornes = df.agg(F.min("horodatage").alias("min"), F.max("horodatage").alias("max")).first()
    dans = df.filter((F.col("horodatage") < F.lit(DEBUT).cast("timestamp")) |
                     (F.col("horodatage") >= F.lit(FIN).cast("timestamp"))).count()
    controle("Horodatages dans la période", dans == 0, f"du {bornes['min']} au {bornes['max']} (UTC), {dans} hors période")

    titre("4. Transformations préparatoires")
    prep = (df.drop("horodatage_texte").withColumn("jour", F.to_date("horodatage"))
              .withColumn("heure", F.hour("horodatage"))
              .withColumn("nb_alertes_calc", nb_al)
              .withColumn("en_alerte", (nb_al > 0).cast("int"))
              .withColumn("tranche_age", F.when(F.col("age") < 18, "0-17").when(F.col("age") < 40, "18-39")
                          .when(F.col("age") < 65, "40-64").when(F.col("age") < 80, "65-79").otherwise("80+")))
    print("Colonnes ajoutées : jour, heure, nb_alertes_calc, en_alerte, tranche_age")

    titre("5. Premiers traitements (agrégations)")
    par_service = (prep.groupBy("service")
                   .agg(F.count("*").alias("mesures"), F.countDistinct("patient_id").alias("patients"),
                        F.round(F.avg("frequence_cardiaque"), 1).alias("fc_moy"),
                        F.round(F.avg("spo2"), 1).alias("spo2_moy"),
                        F.sum("en_alerte").alias("alertes"),
                        F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"))
                   .orderBy("service"))
    par_service.show(truncate=False)
    par_type = (prep.select(F.explode("alertes").alias("type_alerte")).groupBy("type_alerte").count()
                .orderBy(F.desc("count")))
    par_type.show(truncate=False)
    par_gravite = prep.groupBy("niveau_gravite").count().orderBy("niveau_gravite")
    par_gravite.show(truncate=False)
    moniteurs = (prep.groupBy("dispositif_id")
                 .agg(F.count("*").alias("mesures"), F.round(F.avg("spo2"), 1).alias("spo2_moy"),
                      F.round(100 * F.avg("en_alerte"), 1).alias("pct_alerte"))
                 .orderBy("spo2_moy").limit(5))
    print("Les 5 moniteurs à la SpO2 moyenne la plus basse (repérage d'un moniteur défaillant) :")
    moniteurs.show(truncate=False)
    par_jour = prep.groupBy("jour").agg(F.count("*").alias("mesures"), F.sum("en_alerte").alias("alertes")).orderBy("jour")
    par_jour.show(truncate=False)

    if manifeste:
        cli = manifeste["resultats_cliniques_attendus"]
        obtenus = {r["type_alerte"]: r["count"] for r in par_type.collect()}
        controle("Alertes par type = manifeste", obtenus == cli["alertes_par_type"], obtenus)
        grav = {r["niveau_gravite"]: r["count"] for r in par_gravite.collect()}
        controle("Niveaux de gravité = manifeste", grav == cli["niveau_gravite"], grav)
        en_alerte = prep.filter(F.col("en_alerte") == 1).count()
        controle("Mesures en alerte = manifeste", en_alerte == cli["mesures_en_alerte"],
                 f"{en_alerte} (attendu {cli['mesures_en_alerte']})")
        defaillant = manifeste.get("moniteur_defaillant_simule")
        premier = moniteurs.first()["dispositif_id"]
        controle("Moniteur défaillant repéré", premier == defaillant, f"{premier} (simulé : {defaillant})")

    titre("6. Ecriture Parquet (partitionnée par service) et relecture")
    os.makedirs(a.sortie, exist_ok=True)
    parquet = "file://" + os.path.abspath(os.path.join(a.sortie, "sante_mesures_parquet"))
    prep.write.mode("overwrite").partitionBy("service").parquet(parquet)
    relu = spark.read.parquet(parquet)
    nr = relu.count()
    controle("Relecture Parquet", nr == n, f"{nr} lignes relues, {len(relu.columns)} colonnes, partitions par service")

    duree = round(time.time() - t0, 1)
    ok = all(c["ok"] for c in controles)
    titre("7. Verdict")
    print(f"{sum(c['ok'] for c in controles)}/{len(controles)} contrôles conformes en {duree} s")
    print("RESULTAT : données prêtes pour le traitement Spark" if ok else "RESULTAT : écarts à analyser")
    rapport = {"spark": spark.version, "master": sc.master, "entree": a.entree, "documents": n,
               "duree_s": duree, "controles": controles,
               "par_service": [r.asDict() for r in par_service.collect()],
               "moniteurs_spo2_basse": [r.asDict() for r in moniteurs.collect()],
               "verdict": "conforme" if ok else "ecarts"}
    with open(os.path.join(a.sortie, "rapport_spark.json"), "w", encoding="utf-8") as f:
        json.dump(rapport, f, ensure_ascii=False, indent=2, default=str)
    print(f"Rapport : {os.path.join(a.sortie, 'rapport_spark.json')}")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
