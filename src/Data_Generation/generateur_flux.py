#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TP6 - Générateur PROGRESSIF du flux d'événements des moniteurs (SOMDA / KOUMA)

Le flux prolonge l'historique : les patients encore hospitalisés le 7 octobre au soir continuent
d'être surveillés à partir du 8 octobre 2026 00:00 (UTC), par le même moniteur, dans le même service.
Chaque mesure est un « rejeu bruité » d'une de LEURS mesures historiques, tirée au hasard (faible bruit
gaussien) : l'état clinique de chaque patient et la cohérence entre ses constantes sont conservés.

Toutes les --intervalle secondes, un nouveau fichier JSON Lines est déposé (écriture atomique :
fichier temporaire puis renommage) dans le dossier surveillé par Spark. Chaque fichier couvre
--minutes-par-fichier minutes de temps « événementiel ».

Trois types d'événements métier (+ un événement technique de clôture) :
  mesure_vitale (85 %)      fc, spo2, tas, tad, temperature, fr
  alarme_technique (8 %)    capteur_deconnecte | batterie_faible | artefact_signal
  evenement_patient (7 %)   admission | transfert | sortie | mobilisation
  controle                  1 seul, à la fin : fait avancer le temps pour clôturer les dernières fenêtres

Défauts injectés de façon contrôlée (vérité terrain écrite dans verite_terrain.jsonl) :
  invalides 5 %  : json_illisible, champ_manquant, type_inconnu, horodatage_invalide,
                   service_inconnu, valeur_invalide
  doublons  3 %  : même événement réémis 1 à 5 fichiers plus tard (même event_id)
  en retard 4 %  : 5 à 20 min de retard (doit être ACCEPTÉ : retard < filigrane de 30 min)
  très en retard 1 % : 60 à 120 min de retard (doit être ÉCARTÉ par le filigrane)

  python3 ~/tp6/streaming/generateur_flux.py --evenements 10000
"""
import argparse
import datetime as dt
import json
import os
import random
import shutil
import sys
import time

TRAVAIL = os.path.expanduser(os.environ.get("SANTE_TRAVAIL", "~/tp6/travail"))   # SANTE_TRAVAIL : dossier de démonstration séparé
DEBUT = dt.datetime(2026, 10, 8, 0, 0, 0, tzinfo=dt.timezone.utc)
ALARMES = ["capteur_deconnecte", "batterie_faible", "artefact_signal"]
ACTIONS = ["admission", "transfert", "sortie", "mobilisation"]
DEFAUTS = ["json_illisible", "champ_manquant", "type_inconnu", "horodatage_invalide", "service_inconnu",
           "valeur_invalide"]


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def alerte(fc, spo2, tas, temp, fr):
    return (fc > 120 or fc < 50 or spo2 < 92 or tas >= 160 or tas < 90 or temp >= 38.5 or temp < 35.5
            or (fr is not None and fr > 24))


def profils(fichier):
    """Profils des patients présents le 7 octobre après 12:00 (dernière mesure historique) :
    service, moniteur et liste de leurs mesures historiques (constantes vitales)."""
    p = {}
    with open(fichier, encoding="utf-8") as f:
        for l in f:
            d = json.loads(l)
            x = p.setdefault(d["patient_id"], {"service": d["service"], "dispositif_id": d["dispositif_id"],
                                                "derniere": "", "mesures": []})
            x["derniere"] = max(x["derniere"], d["horodatage"])
            x["mesures"].append((d["horodatage"], d["frequence_cardiaque"], d["spo2"], d["tension_systolique"],
                                 d["tension_diastolique"], d["temperature"], d.get("frequence_respiratoire")))
    actifs = {}
    for pid, x in p.items():
        if x["derniere"] >= "2026-10-07T12:00" and len(x["mesures"]) >= 2:
            x["mesures"].sort(key=lambda t: t[:6] + (-1 if t[6] is None else t[6],))   # ordre indépendant de l'export
            actifs[pid] = x
    return actifs


def mesure(rng, pr):
    """Rejeu bruité : une mesure historique du patient tirée au hasard, plus un faible bruit gaussien.
    On conserve ainsi l'état clinique propre à chaque patient ET la cohérence entre ses constantes."""
    _, fc, spo2, tas, tad, temp, fr = rng.choice(pr["mesures"])
    b = lambda v, s, lo, hi: max(lo, min(hi, v + rng.gauss(0, s)))  # noqa: E731
    fc, spo2, tas = int(round(b(fc, 2, 36, 190))), int(round(b(spo2, 0.7, 72, 100))), int(round(b(tas, 3, 72, 225)))
    tad = int(round(min(b(tad, 2, 40, 140), tas - 20)))
    temp = round(b(temp, 0.1, 34.8, 41.4), 1)
    fr = int(round(b(fr, 1, 8, 40))) if fr is not None else None
    return {"fc": fc, "spo2": spo2, "tas": tas, "tad": tad, "temperature": temp, "fr": fr}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--evenements", type=int, default=10000)
    ap.add_argument("--par-fichier", type=int, default=80)
    ap.add_argument("--intervalle", type=float, default=2.0, help="secondes réelles entre deux fichiers")
    ap.add_argument("--minutes-par-fichier", type=int, default=2, help="minutes de temps événementiel par fichier")
    ap.add_argument("--graine", type=int, default=2026)
    ap.add_argument("--historique", default=f"{TRAVAIL}/historique/mesures_50k.jsonl")
    ap.add_argument("--dossier", default=f"{TRAVAIL}/flux")
    ap.add_argument("--reinitialiser", action="store_true", help="vide le dossier du flux avant de commencer")
    a = ap.parse_args()

    entree, tmp, journal = f"{a.dossier}/entree", f"{a.dossier}/tmp", f"{a.dossier}/journal"
    if a.reinitialiser and os.path.exists(a.dossier):
        shutil.rmtree(a.dossier)
    if os.path.exists(entree) and os.listdir(entree):
        sys.exit(f"{entree} n'est pas vide : relancer avec --reinitialiser (et effacer aussi le checkpoint de Spark).")
    for d in (entree, tmp, journal):
        os.makedirs(d, exist_ok=True)
    for f in ("FIN", "verite_terrain.jsonl"):
        if os.path.exists(f"{journal}/{f}"):
            os.remove(f"{journal}/{f}")

    rng = random.Random(a.graine)
    pr = profils(a.historique)
    patients = sorted(pr)
    print(f"{len(patients)} patients encore hospitalisés le 7 octobre au soir : leur surveillance continue dans le flux")
    nb_fichiers = (a.evenements - 1 + a.par_fichier - 1) // a.par_fichier
    vt = open(f"{journal}/verite_terrain.jsonl", "w", encoding="utf-8")
    compte = {"lignes": 0, "par_statut": {}, "par_type": {}, "par_defaut": {}}
    recents = []          # (index_fichier, ligne) d'événements valides à l'heure, candidats au doublon
    n_evt, t_reel0 = 0, time.time()
    derniere_t = DEBUT

    def noter(statut, typ, raison=None, **kw):
        compte["lignes"] += 1
        compte["par_statut"][statut] = compte["par_statut"].get(statut, 0) + 1
        compte["par_type"][typ] = compte["par_type"].get(typ, 0) + 1
        if raison:
            compte["par_defaut"][raison] = compte["par_defaut"].get(raison, 0) + 1
        vt.write(json.dumps({"statut": statut, "type": typ, "raison": raison, **kw}, ensure_ascii=False) + "\n")

    for k in range(nb_fichiers):
        t_fichier = DEBUT + dt.timedelta(minutes=k * a.minutes_par_fichier)
        minute = k * a.minutes_par_fichier
        lignes = []
        for _ in range(min(a.par_fichier, a.evenements - 1 - n_evt)):
            n_evt += 1
            eid = f"EVT-{n_evt:07d}"
            pid = rng.choice(patients)
            p = pr[pid]
            u = rng.random()
            typ = "mesure_vitale" if u < 0.85 else ("alarme_technique" if u < 0.93 else "evenement_patient")
            if typ == "alarme_technique" and rng.random() < 0.25:     # le moniteur défaillant produit plus d'artefacts
                cands = [q for q in patients if pr[q]["dispositif_id"] == "MON-PNE-07"]
                if cands:
                    pid = rng.choice(cands)
                    p = pr[pid]
            t = t_fichier + dt.timedelta(seconds=rng.uniform(0, a.minutes_par_fichier * 60))
            statut, retard = "valide", 0
            v = rng.random()
            if v < 0.04:
                statut, retard = "tardif_accepte", rng.uniform(5, 20)
            elif v < 0.05 and minute >= 150:
                statut, retard = "tardif_rejete", rng.uniform(60, 120)
            t = t - dt.timedelta(minutes=retard)
            e = {"event_id": eid, "type": typ, "event_time": iso(t), "patient_id": pid,
                 "dispositif_id": p["dispositif_id"], "service": p["service"],
                 "emis_le": iso(dt.datetime.now(dt.timezone.utc))}
            info = {}
            if typ == "mesure_vitale":
                m = mesure(rng, p)
                e.update({kk: vv for kk, vv in m.items() if vv is not None})
                info = {"alerte": alerte(m["fc"], m["spo2"], m["tas"], m["temperature"], m["fr"]), "spo2": m["spo2"]}
            elif typ == "alarme_technique":
                e["alarme"] = "artefact_signal" if p["dispositif_id"] == "MON-PNE-07" and rng.random() < 0.6 else rng.choice(ALARMES)
            else:
                e["action"] = rng.choice(ACTIONS)
            raison = None
            if statut == "valide" and rng.random() < 0.05:                 # défaut volontaire
                raison = rng.choice(DEFAUTS if typ == "mesure_vitale" else DEFAUTS[:5])
                if raison == "champ_manquant":
                    del e[rng.choice(["patient_id", "dispositif_id", "service", "event_time"])]
                elif raison == "type_inconnu":
                    e["type"] = rng.choice(["mesure_vitalle", "ALARME", "inconnu"])
                elif raison == "horodatage_invalide":
                    e["event_time"] = rng.choice(["2026-10-08T25:61:00Z", "hier soir", "08/10/2026 10:00"])
                elif raison == "service_inconnu":
                    e["service"] = rng.choice(["Maternité", "Radiologie", "SERVICE_TEST"])
                elif raison == "valeur_invalide":
                    c = rng.choice(["fc", "spo2", "temperature"])
                    e[c] = {"fc": rng.choice([-10, 400, "abc"]), "spo2": rng.choice([150, 12, "N/A"]),
                            "temperature": rng.choice([55.0, "trente-sept"])}[c]
                statut = "invalide"
            ligne = json.dumps(e, ensure_ascii=False)
            if raison == "json_illisible":
                ligne = ligne[: rng.randint(15, len(ligne) - 10)]
            lignes.append(ligne)
            noter(statut, typ, raison, event_id=eid, fichier=k, service=e.get("service"),
                  dispositif_id=e.get("dispositif_id"), event_time=e.get("event_time"), **info)
            if statut == "valide" and typ == "mesure_vitale":
                recents.append((k, ligne, eid, e["service"], e["dispositif_id"], e["event_time"], info))
            derniere_t = max(derniere_t, t)
        # doublons : réémission d'un événement valide d'un des 5 fichiers précédents
        recents = [r for r in recents if r[0] >= k - 5]
        for _ in range(sum(1 for _ in range(len(lignes)) if rng.random() < 0.03)):
            cands = [r for r in recents if r[0] < k]
            if cands:
                r = rng.choice(cands)
                lignes.append(r[1])
                noter("doublon", "mesure_vitale", None, event_id=r[2], fichier=k, service=r[3],
                      dispositif_id=r[4], event_time=r[5], **r[6])
        rng.shuffle(lignes)
        if k == nb_fichiers - 1:          # événement de clôture : fait avancer le temps de 2 h
            n_evt += 1
            tc = derniere_t + dt.timedelta(hours=2)
            e = {"event_id": f"EVT-{n_evt:07d}", "type": "controle", "event_time": iso(tc), "patient_id": "AUCUN",
                 "dispositif_id": "AUCUN", "service": "Cardiologie", "emis_le": iso(dt.datetime.now(dt.timezone.utc))}
            lignes.append(json.dumps(e, ensure_ascii=False))
            noter("controle", "controle", None, event_id=e["event_id"], fichier=k, service=None, dispositif_id=None,
                  event_time=e["event_time"])
        nom = f"flux_{k:05d}.json"
        with open(f"{tmp}/{nom}", "w", encoding="utf-8") as f:
            f.write("\n".join(lignes) + "\n")
        os.replace(f"{tmp}/{nom}", f"{entree}/{nom}")        # dépôt atomique
        vt.flush()
        print(f"\r   fichier {k + 1}/{nb_fichiers} | {compte['lignes']} lignes émises | temps simulé {t_fichier:%d/%m %H:%M}",
              end="", flush=True)
        if k < nb_fichiers - 1:
            time.sleep(a.intervalle)
    vt.close()
    duree = round(time.time() - t_reel0, 1)
    bilan = {"fichiers": nb_fichiers, "evenements_distincts": n_evt, "lignes_emises": compte["lignes"],
             "par_statut": compte["par_statut"], "par_type": compte["par_type"], "defauts_injectes": compte["par_defaut"],
             "duree_emission_s": duree, "debit_emission_lignes_s": round(compte["lignes"] / duree, 1) if duree else None,
             "temps_evenementiel": [iso(DEBUT), iso(derniere_t)], "parametres": vars(a)}
    with open(f"{journal}/bilan_generation.json", "w", encoding="utf-8") as f:
        json.dump(bilan, f, ensure_ascii=False, indent=2)
    open(f"{journal}/FIN", "w").close()
    print(f"\n== Génération terminée en {duree} s : {compte['lignes']} lignes ({n_evt} événements distincts)")
    print(json.dumps({k: bilan[k] for k in ("par_statut", "par_type", "defauts_injectes")}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
