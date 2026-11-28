#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Générateur de données synthétiques - Surveillance des signes vitaux
TP4 (Jalon 2) - Binôme SOMDA Mwingoum Yanis Fadel / KOUMA Lassana

Produit :
  - mesures_signes_vitaux.csv : les mesures (avec anomalies et doublons volontaires)
  - manifeste_generation.json : paramètres, volumes et liste exacte des anomalies injectées

Reproductible : même graine + mêmes paramètres = fichiers identiques octet par octet.
Usage :
  python3 generer_donnees.py                       # lot du TP4 (6 000 mesures, graine 2026)
  python3 generer_donnees.py --nb 6000 --graine 2026 --sortie ../donnees
  TP5 : extension du lot du TP4, conservé à l'identique, jusqu'à 25 000 (ou 50 000) mesures :
  python3 generer_donnees.py --base ../donnees/tp4_initial --nb 25000 --sortie ../donnees
Aucune bibliothèque externe : uniquement la bibliothèque standard de Python 3.
Toutes les données sont fictives (aucune donnée réelle de patient).
"""
import argparse
import csv
import hashlib
import json
import os
import random
from datetime import datetime, timedelta

# ----------------------------------------------------------------------------
# 1. Référentiels métier
# ----------------------------------------------------------------------------
# service : (code, poids dans l'hôpital, intervalle entre deux mesures en heures, profil)
SERVICES = {
    "Cardiologie":      ("CAR", 0.21, 3, "cardio"),
    "Réanimation":      ("REA", 0.07, 2, "rea"),
    "Urgences":         ("URG", 0.24, 3, "urgences"),
    "Pneumologie":      ("PNE", 0.16, 3, "pneumo"),
    "Gériatrie":        ("GER", 0.16, 4, "geriatrie"),
    "Médecine interne": ("MED", 0.16, 4, "medecine"),
}
NB_MONITEURS_PAR_SERVICE = 10
MONITEUR_DEFAILLANT = "MON-PNE-07"   # sous-estime la SpO2 de ~5 points (piste d'analyse Spark)

DEBUT_PERIODE = datetime(2026, 10, 1, 0, 0, 0)
FIN_PERIODE = datetime(2026, 10, 7, 23, 59, 59)

COLONNES = [
    "mesure_id", "patient_id", "sexe", "age", "service", "chambre", "dispositif_id",
    "horodatage", "frequence_cardiaque", "spo2", "tension_systolique",
    "tension_diastolique", "temperature", "frequence_respiratoire",
    "sous_oxygene", "commentaire_soignant",
]

COMMENTAIRES_NORMAUX = [
    "RAS", "Patient calme", "Patient endormi", "Repas pris en totalité",
    "Douleur légère signalée, antalgique donné", "Patient conscient et orienté",
    "Mobilisation au fauteuil, bien tolérée", "Visite de la famille",
]
COMMENTAIRES_ALERTE = {
    "tachycardie": ["Patient agité, palpitations", "Douleur thoracique, ECG demandé"],
    "bradycardie": ["Malaise à la mobilisation", "Patient somnolent, médecin prévenu"],
    "hypoxie": ["Dyspnée, mise sous O2 3 L/min", "Désaturation, kinésithérapie respiratoire"],
    "hypertension": ["Céphalées, tension recontrôlée", "Traitement antihypertenseur administré"],
    "hypotension": ["Pâleur, remplissage vasculaire", "Malaise au lever, patient recouché"],
    "fievre": ["Frissons, hémocultures prélevées", "Fièvre, paracétamol administré"],
    "hypothermie": ["Patient froid, couverture chauffante"],
    "tachypnee": ["Polypnée, gaz du sang demandé"],
}

# ----------------------------------------------------------------------------
# 2. Règles cliniques (identiques à celles du pipeline Logstash)
# ----------------------------------------------------------------------------
def evaluer_alertes(fc, spo2, sys_, dia, temp, fr):
    alertes = []
    if fc > 120: alertes.append("tachycardie")
    if fc < 50: alertes.append("bradycardie")
    if spo2 < 92: alertes.append("hypoxie")
    if sys_ >= 160: alertes.append("hypertension")
    if sys_ < 90: alertes.append("hypotension")
    if temp >= 38.5: alertes.append("fievre")
    if temp < 35.5: alertes.append("hypothermie")
    if fr is not None and fr > 24: alertes.append("tachypnee")
    return alertes


def niveau_gravite(fc, spo2, sys_, temp, alertes):
    if spo2 < 85 or fc > 150 or fc < 40 or sys_ < 80 or temp >= 40.0:
        return "critique"
    if len(alertes) >= 2:
        return "eleve"
    if len(alertes) == 1:
        return "modere"
    return "aucun"


def borner(v, mini, maxi):
    return max(mini, min(maxi, v))


# ----------------------------------------------------------------------------
# 3. Génération des patients et de leurs séries de mesures
# ----------------------------------------------------------------------------
def creer_patient(rng, num, service):
    code, _, intervalle, profil = SERVICES[service]
    age = rng.randint(70, 98) if profil == "geriatrie" else rng.randint(18, 92)
    base = {
        "fc": rng.gauss(78, 9),
        "spo2": rng.uniform(96, 99.5),
        "sys": rng.gauss(126, 13),
        "temp": rng.gauss(36.9, 0.25),
        "fr": rng.gauss(16, 2),
    }
    if profil == "rea":
        base["fc"] += 12; base["spo2"] -= 3; base["fr"] += 4
    elif profil == "pneumo":
        base["spo2"] -= 2.5; base["fr"] += 3
    elif profil == "cardio":
        base["sys"] += 10; base["fc"] += rng.choice([-12, 0, 0, 10])
    elif profil == "geriatrie":
        base["sys"] += 8
    num_lit = rng.randint(1, NB_MONITEURS_PAR_SERVICE)
    # Episode de dégradation (fièvre, tachycardie, désaturation...) pour une partie des patients
    proba_episode = {"rea": 0.55, "urgences": 0.30, "pneumo": 0.30}.get(profil, 0.18)
    episode = None
    if rng.random() < proba_episode:
        episode = rng.choice(["infection", "detresse_resp", "trouble_rythme",
                              "pic_tensionnel", "choc"])
    return {
        "patient_id": f"PAT-{num:05d}",
        "sexe": rng.choice(["F", "M"]),
        "age": age,
        "service": service,
        "chambre": f"{code}-{rng.randint(1, 3)}{num_lit:02d}",
        "dispositif_id": f"MON-{code}-{num_lit:02d}",
        "intervalle": intervalle,
        "base": base,
        "episode": episode,
        "sous_o2_base": base["spo2"] < 94.5,
    }


def mesures_patient(rng, p):
    """Série temporelle de mesures pour un séjour du patient."""
    total_h = (FIN_PERIODE - DEBUT_PERIODE).total_seconds() / 3600
    duree = rng.uniform(12, 96)
    debut_h = rng.uniform(0, max(1.0, total_h - duree * 0.5))
    t = DEBUT_PERIODE + timedelta(hours=debut_h)
    fin = min(FIN_PERIODE, t + timedelta(hours=duree))
    ep_debut = t + timedelta(hours=duree * rng.uniform(0.2, 0.6))
    ep_fin = ep_debut + timedelta(hours=rng.uniform(3, 12))
    serie = []
    b = p["base"]
    while t <= fin:
        fc = b["fc"] + rng.gauss(0, 5)
        spo2 = b["spo2"] + rng.gauss(0, 1.0)
        sys_ = b["sys"] + rng.gauss(0, 8)
        temp = b["temp"] + rng.gauss(0, 0.15)
        fr = b["fr"] + rng.gauss(0, 1.5)
        en_episode = p["episode"] is not None and ep_debut <= t <= ep_fin
        if en_episode:
            e = p["episode"]
            if e == "infection":
                temp += rng.uniform(1.3, 2.8); fc += rng.uniform(18, 40); fr += rng.uniform(3, 9)
            elif e == "detresse_resp":
                spo2 -= rng.uniform(5, 13); fr += rng.uniform(6, 14); fc += rng.uniform(8, 25)
            elif e == "trouble_rythme":
                fc += rng.choice([rng.uniform(40, 75), -rng.uniform(30, 40)])
            elif e == "pic_tensionnel":
                sys_ += rng.uniform(30, 65)
            elif e == "choc":
                sys_ -= rng.uniform(30, 55); fc += rng.uniform(25, 45); spo2 -= rng.uniform(2, 6)
        if p["dispositif_id"] == MONITEUR_DEFAILLANT:
            spo2 -= rng.uniform(4, 6)
        # Bornes physiologiquement plausibles : les données "propres" restent toujours valides
        fc = int(round(borner(fc, 36, 190)))
        spo2 = int(round(borner(spo2, 72, 100)))
        sys_ = int(round(borner(sys_, 72, 225)))
        dia = int(round(borner(sys_ * rng.uniform(0.55, 0.68), 40, sys_ - 20)))
        temp = round(borner(temp, 34.8, 41.4), 1)
        fr = int(round(borner(fr, 8, 40)))
        fr_val = None if rng.random() < 0.08 else fr   # capteur respiratoire absent : champ optionnel
        alertes = evaluer_alertes(fc, spo2, sys_, dia, temp, fr_val)
        sous_o2 = p["sous_o2_base"] or ("hypoxie" in alertes and rng.random() < 0.8)
        if alertes and rng.random() < 0.7:
            commentaire = rng.choice(COMMENTAIRES_ALERTE[rng.choice(alertes)])
        elif rng.random() < 0.25:
            commentaire = rng.choice(COMMENTAIRES_NORMAUX)
        else:
            commentaire = ""
        jitter = timedelta(minutes=rng.randint(-10, 10), seconds=rng.randint(0, 59))
        h = max(DEBUT_PERIODE, min(FIN_PERIODE, t + jitter))
        serie.append({
            "patient_id": p["patient_id"], "sexe": p["sexe"], "age": str(p["age"]),
            "service": p["service"], "chambre": p["chambre"], "dispositif_id": p["dispositif_id"],
            "horodatage": h.strftime("%Y-%m-%d %H:%M:%S"),
            "frequence_cardiaque": str(fc), "spo2": str(spo2),
            "tension_systolique": str(sys_), "tension_diastolique": str(dia),
            "temperature": f"{temp:.1f}",
            "frequence_respiratoire": "" if fr_val is None else str(fr_val),
            "sous_oxygene": "oui" if sous_o2 else "non",
            "commentaire_soignant": commentaire,
        })
        t += timedelta(hours=p["intervalle"])
    return serie


# ----------------------------------------------------------------------------
# 4. Anomalies volontaires (5 catégories) et doublons
# ----------------------------------------------------------------------------
def injecter_champ_manquant(rng, r):
    champ = rng.choice(["patient_id", "service", "horodatage", "frequence_cardiaque",
                        "spo2", "tension_systolique", "temperature"])
    r[champ] = ""
    return champ


def injecter_date_invalide(rng, r):
    jour = r["horodatage"][8:10]
    variantes = [
        ("jour_inexistant", "2026-02-30 " + r["horodatage"][11:]),
        ("heure_invalide", r["horodatage"][:11] + "25:" + r["horodatage"][14:]),
        ("mois_invalide", "2026-13-" + jour + " " + r["horodatage"][11:]),
        ("format_non_reconnu", f"{jour}/10/2026 {r['horodatage'][11:16]}"),
        ("texte", rng.choice(["inconnue", "hier soir", "N/A"])),
        ("hors_periode_futur", "2027-" + r["horodatage"][5:]),
        ("hors_periode_ancien", "1970-01-01 00:00:00"),
    ]
    nom, valeur = rng.choice(variantes)
    r["horodatage"] = valeur
    return nom


def injecter_valeur_incorrecte(rng, r):
    variantes = [
        ("fc_non_numerique", "frequence_cardiaque", rng.choice(["abc", "--", "9O"])),
        ("spo2_non_numerique", "spo2", rng.choice(["N/A", "ERR"])),
        ("temperature_texte", "temperature", "trente-sept"),
        ("fc_impossible", "frequence_cardiaque", rng.choice(["0", "320", "-15"])),
        ("spo2_impossible", "spo2", rng.choice(["135", "12"])),
        ("temperature_impossible", "temperature", rng.choice(["52.0", "18.5"])),
        ("tension_impossible", "tension_systolique", rng.choice(["300", "20"])),
        ("age_impossible", "age", rng.choice(["-4", "150"])),
    ]
    nom, champ, valeur = rng.choice(variantes)
    r[champ] = valeur
    if nom == "tension_impossible" and valeur == "20":
        r["tension_diastolique"] = "15"
    return nom


def injecter_categorie_inconnue(rng, r):
    if rng.random() < 0.75:
        r["service"] = rng.choice(["Maternité", "Ophtalmologie", "Radiologie", "SERVICE_TEST"])
        return "service_inconnu"
    r["sexe"] = rng.choice(["X", "Inconnu"])
    return "sexe_inconnu"


def injecter_format_non_normalise(rng, r):
    """Anomalies de format CORRIGEABLES : le pipeline doit les normaliser, pas les rejeter."""
    variantes = ["service_casse", "temperature_virgule", "temperature_fahrenheit",
                 "sexe_texte", "booleen_variante"]
    nom = rng.choice(variantes)
    if nom == "service_casse":
        brut = {
            "Cardiologie": ["cardiologie", " CARDIOLOGIE "],
            "Réanimation": ["Reanimation", "REA", "réanimation"],
            "Urgences": ["urgences ", "URGENCES"],
            "Pneumologie": ["pneumologie", "PNEUMO"],
            "Gériatrie": ["Geriatrie", "GERIATRIE"],
            "Médecine interne": ["medecine interne", "MEDECINE INTERNE"],
        }[r["service"]]
        r["service"] = rng.choice(brut)
    elif nom == "temperature_virgule":
        r["temperature"] = r["temperature"].replace(".", ",")
    elif nom == "temperature_fahrenheit":
        r["temperature"] = f"{float(r['temperature']) * 9 / 5 + 32:.2f}"
    elif nom == "sexe_texte":
        r["sexe"] = {"F": rng.choice(["f", "Femme", "féminin"]),
                     "M": rng.choice(["m", "Homme", "masculin"])}[r["sexe"]]
    else:
        r["sous_oxygene"] = {"oui": rng.choice(["OUI", "1", "true"]),
                             "non": rng.choice(["NON", "0", "false"])}[r["sous_oxygene"]]
    return nom


CATEGORIES = [
    ("champ_manquant", injecter_champ_manquant, "rejet"),
    ("date_invalide", injecter_date_invalide, "rejet"),
    ("valeur_numerique_incorrecte", injecter_valeur_incorrecte, "rejet"),
    ("categorie_inconnue", injecter_categorie_inconnue, "rejet"),
    ("format_non_normalise", injecter_format_non_normalise, "correction"),
]


# ----------------------------------------------------------------------------
# 5. Programme principal
# ----------------------------------------------------------------------------
def generer_partie(rng, nb, taux_anomalies, taux_doublons, premier_patient=1, premier_id=1):
    """Génère nb mesures distinctes (identifiants à partir de premier_id, patients à partir de
    premier_patient), puis injecte les anomalies et les doublons. Renvoie (lignes, propres, journal, doublons)."""
    noms = list(SERVICES.keys())
    poids = [SERVICES[s][1] for s in noms]
    mesures, num = [], premier_patient - 1
    while len(mesures) < int(nb * 1.1):
        num += 1
        service = rng.choices(noms, weights=poids)[0]
        mesures.extend(mesures_patient(rng, creer_patient(rng, num, service)))
    # On ne garde que nb mesures (mesures manquées par le personnel), triées dans le temps
    mesures = rng.sample(mesures, nb)
    mesures.sort(key=lambda r: (r["horodatage"], r["patient_id"]))
    for i, r in enumerate(mesures, start=premier_id):
        r["mesure_id"] = f"MES-{i:06d}"
    assert len({(r["patient_id"], r["horodatage"]) for r in mesures}) == len(mesures)
    propres = [dict(r) for r in mesures]

    # Anomalies volontaires : réparties à parts égales entre les 5 catégories
    nb_anom = int(round(nb * taux_anomalies))
    nb_anom -= nb_anom % len(CATEGORIES)
    indices = rng.sample(range(nb), nb_anom)
    journal = []
    for k, idx in enumerate(indices):
        cat, fn, traitement = CATEGORIES[k % len(CATEGORIES)]
        variante = fn(rng, mesures[idx])
        journal.append({"mesure_id": mesures[idx]["mesure_id"], "categorie": cat,
                        "variante": variante, "traitement_attendu": traitement})
    journal.sort(key=lambda j: j["mesure_id"])
    anomalies_ids = {j["mesure_id"] for j in journal}

    # Doublons exacts : copies de lignes propres, insérées plus loin dans le fichier
    nb_dbl = int(round(nb * taux_doublons))
    candidats = [i for i, r in enumerate(mesures) if r["mesure_id"] not in anomalies_ids]
    sources = sorted(rng.sample(candidats, nb_dbl))
    lignes = list(mesures)
    doublons = []
    for i in sorted(sources, reverse=True):
        pos = rng.randint(i + 1, len(mesures))
        lignes.insert(pos + (len(lignes) - len(mesures)), dict(mesures[i]))
        doublons.append(mesures[i]["mesure_id"])
    doublons.sort()
    return lignes, propres, journal, doublons


def lire_base(dossier):
    """Lot initial du TP4 (Jalon 2) : CSV et manifeste, repris tels quels."""
    chemin = os.path.join(dossier, "mesures_signes_vitaux.csv")
    with open(chemin, encoding="utf-8", newline="") as f:
        lignes = list(csv.DictReader(f))
    with open(os.path.join(dossier, "manifeste_generation.json"), encoding="utf-8") as f:
        man = json.load(f)
    with open(chemin, "rb") as f:
        sha = hashlib.sha256(f.read()).hexdigest()
    if sha != man["fichier"]["sha256"]:
        raise SystemExit(f"Le lot initial {chemin} ne correspond pas à son manifeste (SHA-256 différent)")
    vus, propres = set(), []
    for r in lignes:
        if r["mesure_id"] not in vus:
            vus.add(r["mesure_id"])
            propres.append(r)
    return lignes, man, sha


def clinique(r):
    fr = int(r["frequence_respiratoire"]) if r["frequence_respiratoire"] else None
    al = evaluer_alertes(int(r["frequence_cardiaque"]), int(r["spo2"]),
                         int(r["tension_systolique"]), int(r["tension_diastolique"]),
                         float(r["temperature"]), fr)
    return al, niveau_gravite(int(r["frequence_cardiaque"]), int(r["spo2"]),
                              int(r["tension_systolique"]), float(r["temperature"]), al)


def main():
    ap = argparse.ArgumentParser(description="Génère le jeu de mesures de signes vitaux.")
    ap.add_argument("--nb", type=int, default=6000, help="nombre TOTAL de mesures distinctes")
    ap.add_argument("--graine", type=int, default=2026, help="graine aléatoire (reproductibilité)")
    ap.add_argument("--taux-anomalies", type=float, default=0.06,
                    help="part des mesures recevant une anomalie volontaire (>= 0.05)")
    ap.add_argument("--taux-doublons", type=float, default=0.02, help="part de lignes dupliquées")
    ap.add_argument("--base", help="dossier du lot initial (TP4) à reprendre tel quel et à étendre")
    ap.add_argument("--sortie", default=os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                      "..", "donnees"))
    a = ap.parse_args()
    os.makedirs(a.sortie, exist_ok=True)

    composition = None
    if a.base:
        # Extension (TP5) : le lot du TP4 est conservé à l'identique (mêmes lignes, mêmes
        # identifiants, mêmes anomalies, mêmes doublons) ; on ajoute des mesures synthétiques
        # produites par les MÊMES règles, pour de nouveaux patients de la même semaine.
        base_lignes, base_man, base_sha = lire_base(a.base)
        nb_base = base_man["volumes"]["enregistrements_distincts"]
        if a.nb <= nb_base:
            raise SystemExit("--nb doit dépasser le volume du lot initial")
        max_pat = max(int(r["patient_id"][4:]) for r in base_lignes if r["patient_id"].startswith("PAT-"))
        premier_patient = (max_pat // 1000 + 1) * 1000 + 1          # ex. PAT-01001 et suivants
        rng = random.Random(a.graine * 1000 + a.nb)                  # graine propre à l'extension
        ext_lignes, ext_propres, ext_journal, ext_doublons = generer_partie(
            rng, a.nb - nb_base, a.taux_anomalies, a.taux_doublons, premier_patient, nb_base + 1)
        lignes = base_lignes + ext_lignes
        journal = base_man["detail_anomalies"] + ext_journal
        doublons = base_man["detail_doublons"] + ext_doublons
        composition = {
            "lot_initial_tp4": {"source": "TP4 (Jalon 2), repris sans modification", "sha256": base_sha,
                                "mesures_distinctes": nb_base, "lignes_donnees": len(base_lignes),
                                "identifiants": f"MES-000001 à MES-{nb_base:06d}",
                                "graine": base_man["parametres"]["graine"]},
            "extension_tp5": {"mesures_distinctes": a.nb - nb_base, "lignes_donnees": len(ext_lignes),
                              "identifiants": f"MES-{nb_base + 1:06d} à MES-{a.nb:06d}",
                              "patients_a_partir_de": f"PAT-{premier_patient:05d}",
                              "graine": a.graine * 1000 + a.nb,
                              "regles": "mêmes référentiels, profils cliniques, période, taux d'anomalies et de doublons"},
        }
        # Mesures propres : celles du TP4 se recalculent à partir de leur version sans anomalie
        rejet_ids = {j["mesure_id"] for j in journal if j["traitement_attendu"] == "rejet"}
        base_cli = base_man["resultats_cliniques_attendus"]
        base_services = base_man["repartition_services"]
        base_patients = base_man["volumes"]["patients"]
        propres_ext = ext_propres
    else:
        rng = random.Random(a.graine)
        lignes, propres_ext, journal, doublons = generer_partie(rng, a.nb, a.taux_anomalies, a.taux_doublons)
        rejet_ids = {j["mesure_id"] for j in journal if j["traitement_attendu"] == "rejet"}
        base_cli, base_services, base_patients = None, {}, 0

    # Ecriture du CSV
    chemin_csv = os.path.join(a.sortie, "mesures_signes_vitaux.csv")
    with open(chemin_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLONNES, lineterminator="\n")
        w.writeheader()
        for r in lignes:
            w.writerow({c: r[c] for c in COLONNES})
    with open(chemin_csv, "rb") as f:
        sha = hashlib.sha256(f.read()).hexdigest()

    # Manifeste : paramètres, volumes et résultats attendus
    par_cat = {}
    for j in journal:
        c = par_cat.setdefault(j["categorie"], {"total": 0, "variantes": {}})
        c["total"] += 1
        c["variantes"][j["variante"]] = c["variantes"].get(j["variante"], 0) + 1
    rejets = sum(1 for j in journal if j["traitement_attendu"] == "rejet")
    stats_alertes, stats_gravite, nb_alerte, nb_index = {}, {}, 0, 0
    if base_cli:
        stats_alertes = dict(base_cli["alertes_par_type"]); stats_gravite = dict(base_cli["niveau_gravite"])
        nb_alerte = base_cli["mesures_en_alerte"]; nb_index = base_cli["mesures_en_alerte"] + base_cli["mesures_normales"]
    for r in propres_ext:
        if r["mesure_id"] in rejet_ids:
            continue
        nb_index += 1
        al, g = clinique(r)
        nb_alerte += 1 if al else 0
        stats_gravite[g] = stats_gravite.get(g, 0) + 1
        for x in al:
            stats_alertes[x] = stats_alertes.get(x, 0) + 1
    services = dict(base_services)
    for r in propres_ext:
        services[r["service"]] = services.get(r["service"], 0) + 1
    patients = base_patients + len({r["patient_id"] for r in propres_ext})
    manifeste = {
        "generateur": "generer_donnees.py",
        "parametres": {"nb": a.nb, "graine": a.graine, "taux_anomalies": a.taux_anomalies,
                       "taux_doublons": a.taux_doublons, "base": "lot initial du TP4" if a.base else None,
                       "periode": [DEBUT_PERIODE.isoformat(), FIN_PERIODE.isoformat()],
                       "fuseau": "UTC"},
        "composition": composition,
        "fichier": {"nom": "mesures_signes_vitaux.csv", "sha256": sha,
                    "lignes_totales": len(lignes) + 1, "ligne_entete": 1,
                    "lignes_donnees": len(lignes)},
        "volumes": {
            "enregistrements_distincts": a.nb,
            "patients": patients,
            "mesures_conformes_avant_anomalies": a.nb,
            "mesures_avec_anomalie": len(journal),
            "part_anomalies_pct": round(100 * len(journal) / a.nb, 2),
            "doublons_exacts": len(doublons),
        },
        "repartition_services": dict(sorted(services.items())),
        "anomalies_par_categorie": par_cat,
        "resultats_attendus_ingestion": {
            "evenements_lus_par_logstash": len(lignes) + 1,
            "entete_ignoree": 1,
            "rejets_qualite": rejets,
            "corrections_appliquees": len(journal) - rejets,
            "doublons_refuses": len(doublons),
            "documents_indexes": a.nb - rejets,
        },
        "resultats_cliniques_attendus": {
            "mesures_en_alerte": nb_alerte,
            "mesures_normales": nb_index - nb_alerte,
            "alertes_par_type": dict(sorted(stats_alertes.items())),
            "niveau_gravite": dict(sorted(stats_gravite.items())),
        },
        "moniteur_defaillant_simule": MONITEUR_DEFAILLANT,
        "detail_anomalies": journal,
        "detail_doublons": doublons,
    }
    with open(os.path.join(a.sortie, "manifeste_generation.json"), "w", encoding="utf-8") as f:
        json.dump(manifeste, f, ensure_ascii=False, indent=2)

    v = manifeste["volumes"]; e = manifeste["resultats_attendus_ingestion"]
    print(f"Fichier            : {chemin_csv}")
    if composition:
        b, x = composition["lot_initial_tp4"], composition["extension_tp5"]
        print(f"Lot initial TP4    : {b['mesures_distinctes']} mesures ({b['identifiants']}), repris à l'identique")
        print(f"Extension TP5      : {x['mesures_distinctes']} mesures ({x['identifiants']}), mêmes règles")
    print(f"Lignes de données  : {len(lignes)} (+1 en-tête)")
    print(f"Mesures distinctes : {v['enregistrements_distincts']} ({v['patients']} patients)")
    print(f"Anomalies          : {v['mesures_avec_anomalie']} ({v['part_anomalies_pct']} %)")
    for c, d in par_cat.items():
        print(f"   - {c:<28}: {d['total']}")
    print(f"Doublons exacts    : {v['doublons_exacts']}")
    print(f"Attendu -> rejets : {e['rejets_qualite']}, indexés : {e['documents_indexes']}, "
          f"doublons refusés : {e['doublons_refuses']}")
    print(f"SHA-256            : {sha}")


if __name__ == "__main__":
    main()
