# -*- coding: utf-8 -*-
"""
TP6 - Composante 2 : application Spark Structured Streaming (SOMDA / KOUMA)

Source      : dossier ~/tp6/travail/flux/entree, alimenté progressivement par generateur_flux.py
              (source « fichiers » : 1 fichier par micro-lot, maxFilesPerTrigger = 1)
Validation  : JSON lisible, champs obligatoires, type connu, horodatage valide, service connu,
              constantes numériques dans les plages de vraisemblance (mêmes règles que Logstash)
Temps       : temps ÉVÉNEMENTIEL (event_time), filigrane (watermark) de 30 minutes
Doublons    : dropDuplicatesWithinWatermark(event_id) : un event_id déjà vu est écarté
Calculs     : fenêtres fixes de 15 minutes
              Q_service  : par service -> nb d'événements, de mesures, d'alertes cliniques,
                           taux d'alerte (%), SpO2 moyenne, alarmes techniques, événements patient
              Q_moniteur : par moniteur -> mesures, SpO2 moyenne, alarmes techniques
Sorties     : Parquet (fenêtres finalisées, mode append), invalides en JSON (un fichier par lot),
              compteurs par lot, progression de chaque requête ; console (mode update) pour la démo
Reprise     : checkpoint par requête dans ~/tp6/travail/checkpoint (relance = reprise exacte)

  spark-submit --master "local[2]" --driver-memory 1g --py-files ~/tp6/spark/commun.py \
               ~/tp6/streaming/app_streaming.py [--console] [--arret-auto]
Arrêt contrôlé : depuis un autre terminal, « touch ~/tp6/travail/STOP » : les requêtes terminent leur
micro-lot en cours puis s'arrêtent proprement ; le checkpoint est conservé. (Ctrl+C arrête aussi la
machine Java brutalement : c'est un arrêt non contrôlé, la reprise reste possible grâce au checkpoint.)
"""
import argparse
import datetime as dt
import json
import os
import sys
import threading
import time

sys.path.insert(0, os.path.expanduser("~/tp6/spark"))
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from commun import LIMITES, SCHEMA_EVENEMENT, SERVICES, TYPES_EVENEMENT, alerte_clinique, en_timestamp, session  # noqa: E402

TRAVAIL = os.path.expanduser(os.environ.get("SANTE_TRAVAIL", "~/tp6/travail"))   # SANTE_TRAVAIL : dossier de démonstration séparé
ENTREE, FIN = f"{TRAVAIL}/flux/entree", f"{TRAVAIL}/flux/journal/FIN"
STOP = f"{TRAVAIL}/STOP"          # arrêt contrôlé : touch ~/tp6/travail/STOP (depuis un autre terminal)
OUT, CK = f"{TRAVAIL}/sorties", f"{TRAVAIL}/checkpoint"
URI = lambda p: "file://" + p  # noqa: E731
FENETRE, FILIGRANE = "15 minutes", "30 minutes"


def maintenant():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def journal(evt, **kw):
    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/executions.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps({"date": maintenant(), "evenement": evt, **kw}, ensure_ascii=False) + "\n")


def en_dict(p):
    if p is None or isinstance(p, dict):
        return p
    j = getattr(p, "json", None)
    if callable(j):
        j = j()
    if isinstance(j, str):
        return json.loads(j)
    return dict(p)


def preparer(spark):
    """Lecture progressive, conversion des types et classification de chaque ligne."""
    brut = (spark.readStream.format("text").option("maxFilesPerTrigger", 1)
            .option("pathGlobFilter", "*.json").load(URI(ENTREE)))
    schema = StructType(SCHEMA_EVENEMENT.fields + [StructField("_corrompu", StringType())])
    e = brut.select(F.col("value").alias("ligne"),
                    F.from_json("value", schema, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrompu"}).alias("e"))
    e = e.select("ligne", "e.*")
    num = lambda c, t: F.expr(f"try_cast({c} AS {t})")  # noqa: E731
    e = (e.withColumn("ts", en_timestamp("event_time"))
          .withColumn("fc_n", num("fc", "int")).withColumn("spo2_n", num("spo2", "int"))
          .withColumn("tas_n", num("tas", "int")).withColumn("tad_n", num("tad", "int"))
          .withColumn("temp_n", num("temperature", "double")).withColumn("fr_n", num("fr", "int")))
    hors = lambda c, k: F.col(c).isNull() | (F.col(c) < LIMITES[k][0]) | (F.col(c) > LIMITES[k][1])  # noqa: E731
    valeur_ko = (hors("fc_n", "fc") | hors("spo2_n", "spo2") | hors("tas_n", "tas") | hors("tad_n", "tad")
                 | hors("temp_n", "temperature")
                 | (F.col("fr").isNotNull() & hors("fr_n", "fr")))
    illisible = (~F.col("ligne").rlike(r"^\s*\{.*\}\s*$")) | F.col("_corrompu").isNotNull() | \
        (F.col("event_id").isNull() & F.col("type").isNull() & F.col("event_time").isNull())
    manquant = F.lit(False)
    for c in ("event_id", "type", "event_time", "patient_id", "dispositif_id", "service"):
        manquant = manquant | F.col(c).isNull()
    raison = (F.when(illisible, "json_illisible")
               .when(manquant, "champ_manquant")
               .when(~F.col("type").isin(TYPES_EVENEMENT), "type_inconnu")
               .when(F.col("ts").isNull(), "horodatage_invalide")
               .when((F.col("type") != "controle") & ~F.col("service").isin(SERVICES), "service_inconnu")
               .when((F.col("type") == "mesure_vitale") & valeur_ko, "valeur_invalide"))
    return e.withColumn("raison_rejet", raison)


def indicateurs(valides):
    """Filigrane -> élimination des doublons -> exclusion du contrôle -> marquage des alertes."""
    w = (valides.withWatermark("ts", FILIGRANE).dropDuplicatesWithinWatermark(["event_id"])
         .filter(F.col("type") != "controle"))
    est = lambda t: (F.col("type") == t).cast("int")  # noqa: E731
    alerte = F.when(F.col("type") == "mesure_vitale",
                    alerte_clinique(F.col("fc_n"), F.col("spo2_n"), F.col("tas_n"), F.col("temp_n"), F.col("fr_n")).cast("int")).otherwise(0)
    return w.withColumn("est_mesure", est("mesure_vitale")).withColumn("est_alarme", est("alarme_technique")) \
            .withColumn("est_evt_patient", est("evenement_patient")).withColumn("alerte", alerte) \
            .withColumn("spo2_mesure", F.when(F.col("type") == "mesure_vitale", F.col("spo2_n")))


def par_service(w):
    a = (w.groupBy(F.window("ts", FENETRE), "service").agg(
        F.count("*").alias("nb_evenements"), F.sum("est_mesure").alias("nb_mesures"),
        F.sum("alerte").alias("nb_alertes_cliniques"), F.avg("spo2_mesure").alias("spo2_moy"),
        F.sum("est_alarme").alias("nb_alarmes_techniques"), F.sum("est_evt_patient").alias("nb_evenements_patient"),
        F.approx_count_distinct("patient_id").alias("patients_actifs_approx")))
    return a.select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "service",
                    "nb_evenements", "nb_mesures", "nb_alertes_cliniques",
                    F.when(F.col("nb_mesures") > 0, F.round(100 * F.col("nb_alertes_cliniques") / F.col("nb_mesures"), 1)).alias("taux_alerte_pct"),
                    F.round("spo2_moy", 2).alias("spo2_moy"), "nb_alarmes_techniques", "nb_evenements_patient",
                    "patients_actifs_approx")


def par_moniteur(w):
    a = (w.groupBy(F.window("ts", FENETRE), "dispositif_id", "service").agg(
        F.sum("est_mesure").alias("nb_mesures"), F.avg("spo2_mesure").alias("spo2_moy"),
        F.sum("est_alarme").alias("nb_alarmes_techniques"), F.sum("alerte").alias("nb_alertes_cliniques")))
    return a.select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"), "dispositif_id", "service",
                    "nb_mesures", F.round("spo2_moy", 2).alias("spo2_moy"), "nb_alarmes_techniques", "nb_alertes_cliniques")


def traiter_lot(df, lot):
    """Requête Q_qualite (foreachBatch) : compteurs du lot et événements invalides mis en quarantaine.
    Écriture idempotente : un lot rejoué après une reprise réécrit les mêmes fichiers (nom = numéro de lot)."""
    rows = df.select("ligne", "event_id", "type", "service", "raison_rejet").collect()
    inval = [r for r in rows if r["raison_rejet"] is not None]
    par_raison = {}
    for r in inval:
        par_raison[r["raison_rejet"]] = par_raison.get(r["raison_rejet"], 0) + 1
    os.makedirs(f"{OUT}/invalides", exist_ok=True)
    os.makedirs(f"{OUT}/compteurs", exist_ok=True)
    with open(f"{OUT}/invalides/lot_{lot:06d}.jsonl", "w", encoding="utf-8") as f:
        for r in inval:
            f.write(json.dumps({"lot": lot, "raison": r["raison_rejet"], "event_id": r["event_id"],
                                "ligne": r["ligne"]}, ensure_ascii=False) + "\n")
    par_type = {}
    for r in rows:
        if r["raison_rejet"] is None:
            par_type[r["type"]] = par_type.get(r["type"], 0) + 1
    with open(f"{OUT}/compteurs/lot_{lot:06d}.json", "w", encoding="utf-8") as f:
        json.dump({"lot": lot, "traite_le": maintenant(), "lignes": len(rows), "valides": len(rows) - len(inval),
                   "invalides": len(inval), "invalides_par_raison": par_raison, "valides_par_type": par_type}, f,
                  ensure_ascii=False)


class Progression(threading.Thread):
    """Enregistre la progression de chaque requête (un enregistrement par micro-lot)."""

    def __init__(self, spark):
        super().__init__(daemon=True)
        self.spark, self.vus, self.stop_, self.verrou = spark, set(), threading.Event(), threading.Lock()

    def releve(self):
        with self.verrou, open(f"{OUT}/progression.jsonl", "a", encoding="utf-8") as f:
            for q in self.spark.streams.active:
                for p in q.recentProgress or []:
                    p = en_dict(p)
                    cle = (p.get("runId"), p.get("name"), p.get("batchId"))
                    if cle not in self.vus:
                        self.vus.add(cle)
                        f.write(json.dumps(p, ensure_ascii=False) + "\n")

    def run(self):
        while not self.stop_.is_set():
            try:
                self.releve()
            except Exception:  # noqa: BLE001 - la journalisation ne doit jamais arrêter le traitement
                pass
            time.sleep(2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--console", action="store_true", help="affiche les fenêtres en cours (mode update)")
    ap.add_argument("--arret-auto", action="store_true", help="s'arrête seul quand le flux est fini et traité")
    a = ap.parse_args()
    spark = session("TP6-streaming", partitions=2)   # ne pas changer entre deux démarrages (état du checkpoint)
    os.makedirs(ENTREE, exist_ok=True)
    reprise = os.path.isdir(f"{CK}/qualite/commits")
    lots_deja = len([x for x in os.listdir(f"{CK}/qualite/commits") if x.isdigit()]) if reprise else 0
    print(f"Spark {spark.version} | {'REPRISE depuis le checkpoint : ' + str(lots_deja) + ' lots déjà validés' if reprise else 'premier démarrage (checkpoint vide)'}", flush=True)
    journal("demarrage", reprise=reprise, lots_deja_valides=lots_deja)

    ev = preparer(spark)
    valides = ev.filter(F.col("raison_rejet").isNull())
    w = indicateurs(valides)
    q1 = (ev.writeStream.queryName("qualite").foreachBatch(traiter_lot)
          .option("checkpointLocation", URI(f"{CK}/qualite")).start())
    q2 = (par_service(w).writeStream.queryName("fenetres_service").outputMode("append").format("parquet")
          .option("path", URI(f"{OUT}/fenetres_service")).option("checkpointLocation", URI(f"{CK}/fenetres_service")).start())
    q3 = (par_moniteur(w).writeStream.queryName("fenetres_moniteur").outputMode("append").format("parquet")
          .option("path", URI(f"{OUT}/fenetres_moniteur")).option("checkpointLocation", URI(f"{CK}/fenetres_moniteur")).start())
    requetes = [q1, q2, q3]
    console = None
    if a.console:
        try:
            console = (par_service(w).writeStream.queryName("console").outputMode("update").format("console")
                       .option("numRows", 12).option("truncate", False)
                       .option("checkpointLocation", URI(f"{CK}/console")).start())
        except Exception as ex:  # noqa: BLE001 - la console est une aide visuelle facultative
            print(f"(console indisponible : {str(ex)[:200]})", flush=True)
    prog = Progression(spark)
    prog.start()
    if os.path.exists(STOP):
        os.remove(STOP)
    print("Requêtes démarrées : " + ", ".join(q.name for q in requetes + ([console] if console else []))
          + f". Arrêt contrôlé : touch {STOP}", flush=True)
    inactif_depuis = None
    try:
        while True:
            time.sleep(3)
            for q in requetes:
                if q.exception() is not None:
                    raise RuntimeError(f"Requête {q.name} en erreur : {q.exception()}")
            if console is not None and console.exception() is not None:
                print(f"(console arrêtée : {str(console.exception())[:200]})", flush=True)
                console = None
            if os.path.exists(STOP):
                os.remove(STOP)
                print(">>> ARRÊT CONTRÔLÉ demandé (fichier STOP) : fin du micro-lot en cours, checkpoint conservé", flush=True)
                t_att = time.time()
                while any(q.status.get("isTriggerActive") for q in requetes) and time.time() - t_att < 30:
                    time.sleep(0.2)
                journal("arret_controle", dernier_lot=(en_dict(q1.lastProgress) or {}).get("batchId"))
                break
            lp = en_dict(q1.lastProgress) or {}
            src = (lp.get("sources") or [{}])[0]
            print(f"   [{dt.datetime.now():%H:%M:%S}] lot {lp.get('batchId')} | lignes du lot {lp.get('numInputRows')} | "
                  f"filigrane {((en_dict(q2.lastProgress) or {}).get('eventTime') or {}).get('watermark')} | "
                  f"fichier {str(src.get('endOffset'))[:60]}", flush=True)
            if a.arret_auto and os.path.exists(FIN):
                calme = all(not q.status.get("isDataAvailable") and not q.status.get("isTriggerActive") for q in requetes)
                inactif_depuis = (inactif_depuis or time.time()) if calme else None
                if inactif_depuis and time.time() - inactif_depuis > 20:
                    print("Flux terminé et entièrement traité : arrêt automatique.", flush=True)
                    break
    except KeyboardInterrupt:
        print("\n>>> Ctrl+C : arrêt non contrôlé (la reprise utilisera le checkpoint)", flush=True)
        journal("interruption_ctrl_c")
    finally:
        prog.stop_.set()
        try:
            prog.releve()            # avant l'arrêt : une requête arrêtée ne figure plus dans spark.streams.active
        except Exception:  # noqa: BLE001
            pass
        for q in requetes + ([console] if console else []):
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        journal("arret", dernier_lot=(en_dict(q1.lastProgress) or {}).get("batchId"))
        spark.stop()


if __name__ == "__main__":
    main()
