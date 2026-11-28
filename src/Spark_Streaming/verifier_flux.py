# -*- coding: utf-8 -*-
"""
TP6 - Vérification du streaming : événements PRODUITS, TRAITÉS et RÉSULTATS (SOMDA / KOUMA)

Compare la vérité terrain écrite par le générateur (statut attendu de chaque ligne) avec :
  - les compteurs par micro-lot et la quarantaine des invalides (requête qualite) ;
  - les fenêtres finalisées écrites en Parquet (fenetres_service, fenetres_moniteur) ;
  - la progression des requêtes (débits, durées, lignes écartées par le filigrane) ;
  - les démarrages et arrêts (preuve de la reprise depuis le checkpoint).
Recalcule indépendamment (en Python pur) les indicateurs attendus de chaque fenêtre et les compare
à ceux produits par Spark.

  spark-submit --master "local[2]" --py-files ~/tp6/spark/commun.py ~/tp6/streaming/verifier_flux.py
"""
import collections
import csv
import datetime as dt
import glob
import json
import os
import sys

sys.path.insert(0, os.path.expanduser("~/tp6/spark"))
from pyspark.sql import functions as F  # noqa: E402

from commun import session, titre  # noqa: E402

TRAVAIL = os.path.expanduser(os.environ.get("SANTE_TRAVAIL", "~/tp6/travail"))   # SANTE_TRAVAIL : dossier de démonstration séparé
OUT, JOURNAL, ENTREE = f"{TRAVAIL}/sorties", f"{TRAVAIL}/flux/journal", f"{TRAVAIL}/flux/entree"
RES = f"{TRAVAIL}/resultats/streaming"


def debut_fenetre(t):
    d = dt.datetime.strptime(t, "%Y-%m-%dT%H:%M:%SZ")
    return d.replace(minute=d.minute - d.minute % 15, second=0).strftime("%Y-%m-%d %H:%M:%S")


def main():
    os.makedirs(RES, exist_ok=True)
    spark = session("TP6-verification-streaming", partitions=4)
    gen = json.load(open(f"{JOURNAL}/bilan_generation.json", encoding="utf-8"))
    vt = [json.loads(l) for l in open(f"{JOURNAL}/verite_terrain.jsonl", encoding="utf-8")]

    # ---------------------------------------------------------------- attendu
    st = collections.Counter(v["statut"] for v in vt)
    inval_att = collections.Counter(v["raison"] for v in vt if v["statut"] == "invalide")
    retenus = [v for v in vt if v["statut"] in ("valide", "tardif_accepte")]
    att_srv = collections.defaultdict(lambda: {"nb_evenements": 0, "nb_mesures": 0, "nb_alertes_cliniques": 0,
                                               "spo2": [], "nb_alarmes_techniques": 0, "nb_evenements_patient": 0})
    att_mon = collections.defaultdict(lambda: {"nb_mesures": 0, "spo2": [], "nb_alarmes_techniques": 0})
    for v in retenus:
        k = (debut_fenetre(v["event_time"]), v["service"])
        a = att_srv[k]
        a["nb_evenements"] += 1
        m = att_mon[(debut_fenetre(v["event_time"]), v["dispositif_id"])]
        if v["type"] == "mesure_vitale":
            a["nb_mesures"] += 1
            a["nb_alertes_cliniques"] += int(v["alerte"])
            a["spo2"].append(v["spo2"])
            m["nb_mesures"] += 1
            m["spo2"].append(v["spo2"])
        elif v["type"] == "alarme_technique":
            a["nb_alarmes_techniques"] += 1
            m["nb_alarmes_techniques"] += 1
        else:
            a["nb_evenements_patient"] += 1

    # ---------------------------------------------------------------- traité
    lots = [json.load(open(f, encoding="utf-8")) for f in sorted(glob.glob(f"{OUT}/compteurs/lot_*.json"))]
    ids = [l["lot"] for l in lots]
    lignes_traitees = sum(l["lignes"] for l in lots)
    inval_obt = collections.Counter()
    for l in lots:
        inval_obt.update(l["invalides_par_raison"])
    fichiers = len(glob.glob(f"{ENTREE}/*.json"))
    def lire(nom):
        """Fenêtres finalisées -> liste de dict ; début de fenêtre formaté par Spark (fuseau UTC de la session),
        pour ne pas dépendre du fuseau horaire de la machine ni de pandas."""
        if not os.path.isdir(f"{OUT}/{nom}"):
            return None
        df = spark.read.parquet("file://" + f"{OUT}/{nom}")
        df = df.withColumn("debut", F.date_format("debut", "yyyy-MM-dd HH:mm:ss")).withColumn("fin", F.date_format("fin", "yyyy-MM-dd HH:mm:ss"))
        return [r.asDict() for r in df.orderBy(*df.columns[:3]).collect()]

    srv, mon = lire("fenetres_service"), lire("fenetres_moniteur")
    prog = [json.loads(l) for l in open(f"{OUT}/progression.jsonl", encoding="utf-8")] if os.path.exists(f"{OUT}/progression.jsonl") else []
    execs = [json.loads(l) for l in open(f"{OUT}/executions.jsonl", encoding="utf-8")] if os.path.exists(f"{OUT}/executions.jsonl") else []

    # ---------------------------------------------------------------- comparaison des fenêtres
    ecarts_srv, ecarts_mon = [], []
    champs = ("nb_evenements", "nb_mesures", "nb_alertes_cliniques", "nb_alarmes_techniques", "nb_evenements_patient")
    obt_srv = {(r["debut"], r["service"]): r for r in srv or []}
    for k, a in sorted(att_srv.items()):
        r = obt_srv.get(k)
        moy = round(sum(a["spo2"]) / len(a["spo2"]), 2) if a["spo2"] else None
        exp = {c: a[c] for c in champs}
        ko = r is None or any(int(r[c] or 0) != v for c, v in exp.items()) or \
            (moy is not None and (r["spo2_moy"] is None or abs(float(r["spo2_moy"]) - moy) > 0.011))
        if ko:
            ecarts_srv.append({"fenetre": k[0], "service": k[1], "attendu": exp, "spo2_attendue": moy,
                               "obtenu": None if r is None else {c: r[c] for c in champs + ("spo2_moy",)}})
    obt_mon = {(r["debut"], r["dispositif_id"]): r for r in mon or []}
    for k, a in sorted(att_mon.items()):
        r = obt_mon.get(k)
        if r is None or int(r["nb_mesures"] or 0) != a["nb_mesures"] or int(r["nb_alarmes_techniques"] or 0) != a["nb_alarmes_techniques"]:
            ecarts_mon.append({"fenetre": k[0], "moniteur": k[1], "attendu": a["nb_mesures"],
                               "obtenu": None if r is None else r["nb_mesures"]})
    doublons_srv = len(srv or []) - len(obt_srv)

    # ---------------------------------------------------------------- performance et filigrane
    def par_req(nom):
        return [p for p in prog if p.get("name") == nom]

    perf = {}
    for nom in ("qualite", "fenetres_service", "fenetres_moniteur"):
        ps = [p for p in par_req(nom) if p.get("numInputRows", 0) > 0]
        if ps:
            perf[nom] = {"micro_lots_avec_donnees": len(ps),
                         "lignes": sum(p["numInputRows"] for p in ps),
                         "debit_moyen_lignes_s": round(sum(p.get("processedRowsPerSecond") or 0 for p in ps) / len(ps), 1),
                         "duree_moy_lot_ms": round(sum((p.get("durationMs") or {}).get("triggerExecution", 0) for p in ps) / len(ps))}
    ecartes_filigrane = sum(op.get("numRowsDroppedByWatermark", 0) for p in par_req("fenetres_service")
                            for op in (p.get("stateOperators") or []))
    latences = []
    for l in lots:
        f = f"{ENTREE}/flux_{l['lot']:05d}.json"
        if os.path.exists(f):
            t = dt.datetime.fromisoformat(l["traite_le"]).timestamp() - os.path.getmtime(f)
            latences.append(t)

    # ---------------------------------------------------------------- affichage
    titre("1. Événements PRODUITS (générateur)")
    print(f"Fichiers déposés : {gen['fichiers']} | lignes émises : {gen['lignes_emises']} | événements distincts : {gen['evenements_distincts']}")
    print(f"Par statut : {dict(st)}")
    print(f"Par type : {gen['par_type']}")
    print(f"Émission : {gen['duree_emission_s']} s, {gen['debit_emission_lignes_s']} lignes/s ; temps événementiel {gen['temps_evenementiel']}")
    titre("2. Événements TRAITÉS (Spark)")
    print(f"Micro-lots de la requête qualite : {len(lots)} (fichiers : {fichiers}) | numéros {min(ids) if ids else '-'} à {max(ids) if ids else '-'} | "
          f"continus et sans doublon : {sorted(ids) == list(range(len(ids)))}")
    print(f"Lignes lues : {lignes_traitees} (émises : {gen['lignes_emises']})")
    print(f"Invalides mis en quarantaine : {sum(inval_obt.values())} (attendus : {sum(inval_att.values())})")
    for r in sorted(set(inval_att) | set(inval_obt)):
        print(f"   {r:<22} obtenu {inval_obt.get(r, 0):>4}   attendu {inval_att.get(r, 0):>4}")
    print(f"Doublons écartés (attendus) : {st['doublon']} | lignes écartées par le filigrane : {ecartes_filigrane} (très en retard attendus : {st['tardif_rejete']})")
    print(f"Retards de 5 à 20 min ACCEPTÉS : {st['tardif_accepte']} (comptés dans leurs fenêtres)")
    for nom, v in perf.items():
        print(f"   {nom:<18} {v}")
    if latences:
        lt = sorted(latences)
        print(f"Délai dépôt du fichier -> fin du micro-lot qualite : médian {lt[len(lt) // 2]:.1f} s, moyen {sum(lt) / len(lt):.1f} s, "
              f"max {lt[-1]:.1f} s (le max inclut les fichiers accumulés pendant l'arrêt)")
    titre("3. RÉSULTATS analytiques (fenêtres de 15 min finalisées)")
    if srv is not None:
        print(f"Fenêtres par service : {len(srv)} (attendues {len(att_srv)}) ; en double : {doublons_srv} ; écarts : {len(ecarts_srv)}")
        print(f"Fenêtres par moniteur : {len(mon)} (attendues {len(att_mon)}) ; écarts : {len(ecarts_mon)}")
        print(f"Événements comptés dans les fenêtres : {sum(r['nb_evenements'] for r in srv)} (attendus {len(retenus)})")
        tot = collections.defaultdict(lambda: [0, 0, 0])
        for r in srv:
            t = tot[r["service"]]
            t[0] += r["nb_mesures"]; t[1] += r["nb_alertes_cliniques"]; t[2] += r["nb_alarmes_techniques"]  # noqa: E702
        print(f"   {'service':<18}{'mesures':>9}{'alertes':>9}{'taux %':>8}{'alarmes tech.':>15}")
        for s_, (m_, al_, at_) in sorted(tot.items()):
            print(f"   {s_:<18}{m_:>9}{al_:>9}{100 * al_ / max(m_, 1):>8.1f}{at_:>15}")
        mo = collections.defaultdict(lambda: [0, 0.0, 0])
        for r in mon:
            x = mo[r["dispositif_id"]]
            if r["nb_mesures"] and r["spo2_moy"] is not None:
                x[0] += r["nb_mesures"]; x[1] += r["spo2_moy"] * r["nb_mesures"]  # noqa: E702
            x[2] += r["nb_alarmes_techniques"] or 0
        spo2_mon = sorted(((v[1] / v[0], k) for k, v in mo.items() if v[0] >= 20))
        print("Moniteurs à la SpO2 moyenne la plus basse dans le flux :", [(k, round(v, 1)) for v, k in spo2_mon[:3]])
        print("Moniteurs avec le plus d'alarmes techniques :", sorted(((v[2], k) for k, v in mo.items()), reverse=True)[:3])
    titre("4. Démarrages et arrêts (preuve de reprise)")
    for e in execs:
        print("  ", e)
    controles = {
        "lots_continus_sans_doublon": sorted(ids) == list(range(len(ids))),
        "toutes_les_lignes_lues_une_fois": lignes_traitees == gen["lignes_emises"],
        "invalides_conformes": inval_obt == inval_att,
        "fenetres_service_conformes": srv is not None and not ecarts_srv and len(srv) == len(att_srv) and doublons_srv == 0,
        "fenetres_moniteur_conformes": mon is not None and not ecarts_mon and len(mon) == len(att_mon),
        "filigrane_conforme": ecartes_filigrane == st["tardif_rejete"],
        "au_moins_10000_evenements": gen["lignes_emises"] >= 10000,
    }
    titre("5. Verdict")
    for k, v in controles.items():
        print(f"[{'OK ' if v else 'KO '}] {k}")
    bilan = {"produits": {"lignes": gen["lignes_emises"], "par_statut": dict(st), "par_type": gen["par_type"]},
             "traites": {"micro_lots": len(lots), "lignes": lignes_traitees, "invalides": dict(inval_obt),
                         "ecartes_filigrane": ecartes_filigrane, "performance": perf,
                         "latence_mediane_s": round(sorted(latences)[len(latences) // 2], 2) if latences else None,
                         "latence_max_s": round(max(latences), 2) if latences else None},
             "resultats": {"fenetres_service": len(srv or []), "fenetres_moniteur": len(mon or []), "evenements_dans_fenetres": sum(r["nb_evenements"] for r in srv or []),
                           "ecarts_service": ecarts_srv[:20], "ecarts_moniteur": ecarts_mon[:20]},
             "executions": execs, "controles": controles}
    with open(f"{RES}/bilan_streaming.json", "w", encoding="utf-8") as f:
        json.dump(bilan, f, ensure_ascii=False, indent=2, default=str)
    for nom, lignes_ in (("fenetres_service", srv), ("fenetres_moniteur", mon)):
        if lignes_:
            with open(f"{RES}/{nom}.csv", "w", encoding="utf-8", newline="") as f:
                wr = csv.DictWriter(f, fieldnames=list(lignes_[0].keys()))
                wr.writeheader()
                wr.writerows(lignes_)
    print(f"Bilan : {RES}/bilan_streaming.json")
    spark.stop()


if __name__ == "__main__":
    main()
