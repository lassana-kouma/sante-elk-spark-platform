#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Projet final ELK + Spark - Intégration, scénarios métier et validation globale
Binôme : SOMDA Mwingoum Yanis Fadel - KOUMA Lassana

À lancer sur ELK-01 (utilisateur student, pas besoin de sudo) :

  python3 final.py etat          # disponibilité de tous les composants (Elasticsearch, Kibana, Logstash, SPARK-01)
  python3 final.py resultats     # réindexe les résultats Spark (batch, streaming, GraphX) dans Elasticsearch
  python3 final.py kibana        # importe les vues de données, les visualisations et les 2 tableaux de bord
  python3 final.py requetes      # recherches, filtres et agrégations Elasticsearch de démonstration
  python3 final.py scenarios     # les deux scénarios métier complets, de la donnée brute à la décision
  python3 final.py verifier      # validation globale (mission 6), rapport JSON
  sudo python3 final.py demo-ingestion   # démonstration filmée : nouveau lot généré -> Logstash -> index de démo

Les résultats Spark sont copiés depuis SPARK-01 dans ~/final/spark (voir commandes_FINAL.txt).
Bibliothèque standard Python uniquement.
"""
import argparse
import collections
import csv
import datetime as dt
import glob
import json
import os
import socket
import subprocess
import sys
import urllib.error
import urllib.request
import uuid

ES = os.environ.get("ES", "http://elk-01:9200")
KIBANA = os.environ.get("KIBANA", "http://elk-01:5601")
ICI = os.path.dirname(os.path.abspath(__file__))
SPARK = os.path.expanduser(os.environ.get("SPARK_RESULTATS", "~/final/spark"))
SORTIE = os.path.expanduser("~/final/validation")
NDJSON = os.path.join(os.path.dirname(ICI), "Elasticsearch", "kibana_tableaux_de_bord.ndjson")
MANIFESTE = "/opt/sante/tp5/donnees/50k/manifeste_generation.json"
IDX_MES, IDX_REJ = "sante-mesures-50k", "sante-rejets-50k"
IDX_MON, IDX_FEN, IDX_PAT = "sante-spark-moniteurs", "sante-flux-fenetres", "sante-graphe-patients"
MONITEUR_DEFAILLANT = "MON-PNE-07"


# ============================================================================ outils
def titre(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78, flush=True)


def http(methode, url, corps=None, entetes=None, brut=None, delai=120):
    data = brut if brut is not None else (json.dumps(corps).encode() if corps is not None else None)
    h = {"Content-Type": "application/json"}
    h.update(entetes or {})
    req = urllib.request.Request(url, data=data, method=methode, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=delai) as r:
            t = r.read().decode("utf-8", "replace")
            return r.status, (json.loads(t) if t.strip()[:1] in "{[" else t)
    except urllib.error.HTTPError as e:
        t = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(t)
        except ValueError:
            return e.code, t
    except (urllib.error.URLError, socket.timeout, ConnectionError) as e:
        return 0, str(e)


def es(methode, chemin, corps=None):
    code, r = http(methode, ES + chemin, corps)
    if code == 0:
        sys.exit(f"Elasticsearch injoignable ({ES}) : {r}")
    return code, r


def compte(index):
    code, r = es("GET", f"/{index}/_count")
    return r.get("count") if code == 200 else None


def chercher(index, corps):
    code, r = es("POST", f"/{index}/_search", corps)
    if code != 200:
        raise RuntimeError(f"recherche {index} : {code} {str(r)[:300]}")
    return r


def lire_csv(chemin):
    """Fichier CSV simple ou dossier CSV écrit par Spark (part-*.csv)."""
    if os.path.isdir(chemin):
        parts = sorted(glob.glob(os.path.join(chemin, "part-*.csv")))
        if not parts:
            raise FileNotFoundError(chemin)
        chemin = parts[0]
    with open(chemin, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def trouver(*noms):
    for n in noms:
        p = os.path.join(SPARK, n)
        if os.path.exists(p):
            return p
    raise FileNotFoundError(" ou ".join(os.path.join(SPARK, n) for n in noms) +
                            " : copier d'abord les résultats depuis SPARK-01 (voir commandes_FINAL.txt)")


def nombre(v, type_=float):
    try:
        return type_(float(v)) if type_ is int else type_(v)
    except (TypeError, ValueError):
        return None


def ok(b):
    return "[OK ]" if b else "[KO ]"


# ============================================================================ etat
def cmd_etat(a):
    titre("1. Cluster Elasticsearch")
    _, h = es("GET", "/_cluster/health")
    print(f"Cluster {h['cluster_name']} : statut {h['status'].upper()}, {h['number_of_nodes']} nœuds, "
          f"{h['active_primary_shards']} shards primaires, {h['active_shards']} shards au total, "
          f"{h['unassigned_shards']} non assignés")
    _, n = es("GET", "/_cat/nodes?format=json&h=name,ip,node.role,master,version,heap.percent,ram.percent,cpu,load_1m")
    print(f"   {'nœud':<10}{'adresse':<17}{'rôles':<14}{'maître':<8}{'version':<9}{'heap%':>6}{'ram%':>6}{'cpu%':>6}")
    for x in sorted(n, key=lambda x: x["name"]):
        print(f"   {x['name']:<10}{x['ip']:<17}{x['node.role']:<14}{x['master']:<8}{x['version']:<9}"
              f"{x['heap.percent']:>6}{x['ram.percent']:>6}{x['cpu']:>6}")
    titre("2. Index du projet")
    _, idx = es("GET", "/_cat/indices/sante-*?format=json&h=index,health,pri,rep,docs.count,store.size&s=index")
    print(f"   {'index':<26}{'santé':<8}{'prim.':>6}{'répl.':>6}{'documents':>11}{'taille':>10}")
    for x in idx:
        print(f"   {x['index']:<26}{x['health']:<8}{x['pri']:>6}{x['rep']:>6}{x['docs.count']:>11}{x['store.size']:>10}")
    _, al = es("GET", "/_cat/aliases/sante-*?format=json&h=alias,index")
    if al:
        print("   Alias : " + ", ".join(f"{x['alias']} -> {x['index']}" for x in al))
    titre("3. Kibana")
    code, s = http("GET", KIBANA + "/api/status")
    if code == 200:
        print(f"Kibana {s.get('version', {}).get('number')} : {s.get('status', {}).get('overall', {}).get('level')} "
              f"({KIBANA})")
    else:
        print(f"Kibana injoignable sur {KIBANA} ({code})")
    titre("4. Logstash")
    for cmd in (["systemctl", "is-active", "logstash"],):
        r = subprocess.run(cmd, capture_output=True, text=True)
        print("Service logstash (système) : " + (r.stdout.strip() or r.stderr.strip()) +
              "  (normal : l'ingestion est lancée à la demande par l'outil tp5.py, avec la configuration v2)")
    conf = os.path.expanduser("~/tp5/logstash/v2")
    if os.path.isdir(conf):
        print("Configuration du pipeline fiabilisé : " + ", ".join(sorted(os.listdir(conf))))
    for p in ("/opt/sante/tp5/preuves/tp6-historique.json",):
        if os.path.exists(p):
            d = json.load(open(p, encoding="utf-8"))
            print(f"Dernière ingestion : {os.path.basename(p)} -> {json.dumps(d, ensure_ascii=False)[:220]}")
    titre("5. SPARK-01")
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "student@spark-01",
                        "/opt/spark/bin/spark-submit --version 2>&1 | grep -m2 -E 'version|Scala' ; nproc ; free -h | head -2"],
                       capture_output=True, text=True, timeout=60)
    print(r.stdout.strip() or ("SPARK-01 injoignable par ssh : " + r.stderr.strip()))


# ============================================================================ resultats
MAPPINGS = {
    IDX_MON: {"properties": {
        "service": {"type": "keyword"}, "dispositif_id": {"type": "keyword"}, "mesures": {"type": "integer"},
        "spo2_moy": {"type": "float"}, "pct_alerte": {"type": "float"}, "moy_autres": {"type": "float"},
        "ecart": {"type": "float"}, "z": {"type": "float"}, "suspect": {"type": "boolean"},
        "source": {"type": "keyword"}, "importe_le": {"type": "date"}}},
    IDX_FEN: {"properties": {
        "type": {"type": "keyword"}, "debut": {"type": "date"}, "fin": {"type": "date"},
        "service": {"type": "keyword"}, "dispositif_id": {"type": "keyword"},
        "nb_evenements": {"type": "integer"}, "nb_mesures": {"type": "integer"},
        "nb_alertes_cliniques": {"type": "integer"}, "taux_alerte_pct": {"type": "float"},
        "spo2_moy": {"type": "float"}, "nb_alarmes_techniques": {"type": "integer"},
        "nb_evenements_patient": {"type": "integer"}, "patients_actifs_approx": {"type": "integer"},
        "source": {"type": "keyword"}, "importe_le": {"type": "date"}}},
    IDX_PAT: {"properties": {
        "patient_id": {"type": "keyword"}, "service": {"type": "keyword"}, "chambre": {"type": "keyword"},
        "moniteur": {"type": "keyword"}, "groupe": {"type": "keyword"}, "taille_groupe": {"type": "integer"},
        "pagerank": {"type": "float"}, "degre_contact": {"type": "integer"},
        "distance_cas_index": {"type": "integer"}, "recouvrement_h": {"type": "float"},
        "nb_fievre": {"type": "integer"}, "cas_index": {"type": "boolean"},
        "moniteur_defaillant": {"type": "boolean"}, "present_dans_flux": {"type": "boolean"},
        "evenements_flux": {"type": "integer"}, "alertes_flux": {"type": "integer"},
        "priorite": {"type": "keyword"}, "source": {"type": "keyword"}, "importe_le": {"type": "date"}}},
}


def alerte_flux(e):
    """Même règle d'alerte que Logstash (TP4) et Spark (commun.py)."""
    def v(c):
        return nombre(e.get(c))
    fc, spo2, tas, t, fr = v("fc"), v("spo2"), v("tas"), v("temperature"), v("fr")
    if None in (fc, spo2, tas, t):
        return False
    return (fc > 120 or fc < 50 or spo2 < 92 or tas >= 160 or tas < 90 or t >= 38.5 or t < 35.5
            or (fr is not None and fr > 24))


def presence_flux():
    """Patients vus dans le flux du 8 octobre (événements valides, sans doublon)."""
    dossier = os.path.join(SPARK, "flux_entree")
    vus, ev, al = set(), collections.Counter(), collections.Counter()
    for f in sorted(glob.glob(os.path.join(dossier, "*.json"))):
        for l in open(f, encoding="utf-8"):
            try:
                e = json.loads(l)
            except ValueError:
                continue
            p, i = e.get("patient_id"), e.get("event_id")
            if not p or not i or i in vus or e.get("type") not in ("mesure_vitale", "alarme_technique",
                                                                   "evenement_patient"):
                continue
            vus.add(i)
            ev[p] += 1
            if e.get("type") == "mesure_vitale" and alerte_flux(e):
                al[p] += 1
    return ev, al


def indexer(index, docs, id_doc):
    es("DELETE", f"/{index}")
    code, r = es("PUT", f"/{index}", {"settings": {"number_of_shards": 1, "number_of_replicas": 1},
                                       "mappings": MAPPINGS[index]})
    if code != 200:
        sys.exit(f"création de {index} : {r}")
    lignes = []
    for d in docs:
        lignes.append(json.dumps({"index": {"_index": index, "_id": id_doc(d)}}))
        lignes.append(json.dumps(d, ensure_ascii=False))
    erreurs = 0
    for i in range(0, len(lignes), 2000):
        corps = ("\n".join(lignes[i:i + 2000]) + "\n").encode("utf-8")
        code, r = http("POST", ES + "/_bulk?refresh=wait_for", brut=corps,
                       entetes={"Content-Type": "application/x-ndjson"})
        if code != 200:
            sys.exit(f"_bulk {index} : {code} {str(r)[:300]}")
        erreurs += sum(1 for it in r["items"] if it["index"].get("error"))
    n = compte(index)
    print(f"   {index:<24} {n:>6} documents indexés (attendus {len(docs)}, erreurs {erreurs})  {ok(n == len(docs))}")
    return n


def cmd_resultats(a):
    maintenant = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    titre("Réindexation des résultats Spark dans Elasticsearch")
    # --- batch : score z des moniteurs
    mon = []
    for r in lire_csv(trouver("resultats/batch/A3_moniteurs_zscore", "resultats/batch/A3_moniteurs_zscore.csv")):
        d = {k: (r[k] if k in ("service", "dispositif_id") else nombre(r[k])) for k in r}
        d["mesures"] = nombre(r["mesures"], int)
        d["suspect"] = d["ecart"] is not None and d["z"] is not None and d["ecart"] <= -2 and d["z"] <= -3
        d.update(source="spark-batch A3", importe_le=maintenant)
        mon.append(d)
    print(f"Batch (A3) : {len(mon)} moniteurs, dont suspects : {[m['dispositif_id'] for m in mon if m['suspect']]}")
    indexer(IDX_MON, mon, lambda d: d["dispositif_id"])
    # --- streaming : fenêtres de 15 minutes
    fen = []
    for type_, nom in (("service", "fenetres_service.csv"), ("moniteur", "fenetres_moniteur.csv")):
        for r in lire_csv(trouver("resultats/streaming/" + nom)):
            d = {"type": type_, "source": "spark-structured-streaming", "importe_le": maintenant,
                 "debut": r["debut"].replace(" ", "T") + "Z", "fin": r["fin"].replace(" ", "T") + "Z",
                 "service": r["service"], "dispositif_id": r.get("dispositif_id") or None}
            for k, v in r.items():
                if k not in d:
                    d[k] = nombre(v, int) if k.startswith(("nb_", "patients")) else nombre(v)
            fen.append(d)
    print(f"Streaming : {len(fen)} fenêtres de 15 min (par service et par moniteur)")
    indexer(IDX_FEN, fen, lambda d: f"{d['type']}|{d['debut']}|{d['dispositif_id'] or d['service']}")
    # --- GraphX : une ligne par patient, enrichie par la présence dans le flux
    ev, al = presence_flux()
    pat = []
    for r in lire_csv(trouver("resultats/graphe/F_patients.csv")):
        dist = nombre(r["distance_cas_index"], int)
        d = {"patient_id": r["patient_id"], "service": r["service"], "chambre": r["chambre"], "moniteur": r["moniteur"],
             "groupe": r["groupe"], "taille_groupe": nombre(r["taille_groupe"], int), "pagerank": nombre(r["pagerank"]),
             "degre_contact": nombre(r["degre_contact"], int), "distance_cas_index": dist,
             "recouvrement_h": nombre(r["recouvrement_h"]), "nb_fievre": nombre(r["nb_fievre"], int),
             "cas_index": dist == 0, "moniteur_defaillant": r["moniteur"] == MONITEUR_DEFAILLANT,
             "present_dans_flux": ev[r["patient_id"]] > 0, "evenements_flux": ev[r["patient_id"]],
             "alertes_flux": al[r["patient_id"]], "source": "graphx", "importe_le": maintenant}
        p = []
        if dist == 0:
            p.append("cas index")
        elif dist == 1:
            p.append("contact direct")
        elif dist is not None:
            p.append(f"contact de niveau {dist}")
        if d["moniteur_defaillant"]:
            p.append("SpO2 à recontrôler")
        d["priorite"] = " + ".join(p) if p else None
        pat.append(d)
    print(f"GraphX : {len(pat)} patients ; {sum(1 for p in pat if p['present_dans_flux'])} encore présents dans le "
          f"flux du 8 octobre")
    indexer(IDX_PAT, pat, lambda d: d["patient_id"])


# ============================================================================ kibana
def cmd_kibana(a):
    fichier = a.fichier or NDJSON
    titre(f"Import des objets Kibana : {os.path.basename(fichier)}")
    limite = "----final" + uuid.uuid4().hex
    contenu = open(fichier, "rb").read()
    corps = (f"--{limite}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"objets.ndjson\"\r\n"
             f"Content-Type: application/ndjson\r\n\r\n").encode() + contenu + f"\r\n--{limite}--\r\n".encode()
    code, r = http("POST", KIBANA + "/api/saved_objects/_import?overwrite=true", brut=corps,
                   entetes={"kbn-xsrf": "true", "Content-Type": f"multipart/form-data; boundary={limite}"})
    if code != 200:
        sys.exit(f"Import refusé ({code}) : {str(r)[:800]}")
    print(f"Succès : {r.get('success')} ; objets importés : {r.get('successCount')}")
    for e in r.get("errors", []):
        print("   ERREUR", e.get("type"), e.get("title") or e.get("id"), json.dumps(e.get("error"))[:200])
    par_type = collections.Counter(x["type"] for x in r.get("successResults", []))
    print("   " + ", ".join(f"{k} : {v}" for k, v in sorted(par_type.items())))
    for x in r.get("successResults", []):
        if x["type"] == "dashboard":
            print(f"   Tableau de bord « {x['meta']['title']} » : "
                  f"{KIBANA.replace('elk-01', '192.168.11.211')}/app/dashboards#/view/{x['id']}")


# ============================================================================ requetes
def cmd_requetes(a):
    titre("R1 - Recherche plein texte (champ text analysé, score de pertinence)")
    r = chercher(IDX_MES, {"query": {"match": {"commentaire_soignant": "dyspnée"}}, "size": 3,
                           "_source": ["patient_id", "service", "spo2", "commentaire_soignant"]})
    print(f"« dyspnée » : {r['hits']['total']['value']} mesures ; meilleur score {r['hits']['max_score']:.2f}")
    for h in r["hits"]["hits"]:
        s = h["_source"]
        print(f"   {s['patient_id']}  {s['service']:<12} SpO2 {s['spo2']}  « {s['commentaire_soignant']} »")
    titre("R2 - Filtres combinés (bool : term + range, sans calcul de score)")
    r = chercher(IDX_MES, {"size": 0, "track_total_hits": True, "query": {"bool": {"filter": [
        {"term": {"service": "Pneumologie"}}, {"range": {"spo2": {"lt": 90}}},
        {"range": {"horodatage": {"gte": "2026-10-05T00:00:00Z", "lt": "2026-10-08T00:00:00Z"}}}]}},
        "aggs": {"m": {"terms": {"field": "dispositif_id", "size": 3}}}})
    print(f"Pneumologie, SpO2 < 90 %, du 5 au 7 octobre : {r['hits']['total']['value']} mesures ; moniteurs : " +
          ", ".join(f"{b['key']} ({b['doc_count']})" for b in r["aggregations"]["m"]["buckets"]))
    titre("R3 - Agrégations : profil clinique par service")
    r = chercher(IDX_MES, {"size": 0, "aggs": {"s": {"terms": {"field": "service", "size": 6}, "aggs": {
        "spo2": {"avg": {"field": "spo2"}}, "fc": {"avg": {"field": "frequence_cardiaque"}},
        "alerte": {"filter": {"term": {"statut": "alerte"}}},
        "patients": {"cardinality": {"field": "patient_id"}}}}}})
    print(f"   {'service':<18}{'mesures':>9}{'patients':>10}{'SpO2 moy':>10}{'FC moy':>8}{'% alerte':>10}")
    for b in r["aggregations"]["s"]["buckets"]:
        print(f"   {b['key']:<18}{b['doc_count']:>9}{b['patients']['value']:>10}{b['spo2']['value']:>10.1f}"
              f"{b['fc']['value']:>8.1f}{100 * b['alerte']['doc_count'] / b['doc_count']:>10.1f}")
    titre("R4 - Agrégation temporelle (date_histogram) : alertes par jour")
    r = chercher(IDX_MES, {"size": 0, "query": {"term": {"statut": "alerte"}}, "aggs": {"j": {"date_histogram": {
        "field": "horodatage", "calendar_interval": "day"}, "aggs": {"t": {"terms": {"field": "alertes", "size": 1}}}}}})
    for b in r["aggregations"]["j"]["buckets"]:
        t = b["t"]["buckets"][0]["key"] if b["t"]["buckets"] else "-"
        print(f"   {b['key_as_string'][:10]} : {b['doc_count']:>4} mesures en alerte (type le plus fréquent : {t})")
    titre("R5 - Qualité : rejets par catégorie et motif le plus fréquent")
    r = chercher(IDX_REJ, {"size": 0, "aggs": {"c": {"terms": {"field": "categorie_anomalie", "size": 6}, "aggs": {
        "m": {"terms": {"field": "motifs_rejet", "size": 1}}}}}})
    for b in r["aggregations"]["c"]["buckets"]:
        print(f"   {b['key']:<30}{b['doc_count']:>6}   motif principal : {b['m']['buckets'][0]['key']}")


# ============================================================================ scenarios
def cmd_scenarios(a):
    s1()
    s2()


def s1():
    titre("SCÉNARIO 1 - Un moniteur défaillant fausse la surveillance de la Pneumologie")
    print("Étape 1 - Elasticsearch (données ingérées par Logstash) : SpO2 moyenne des moniteurs de Pneumologie")
    r = chercher(IDX_MES, {"size": 0, "query": {"term": {"service": "Pneumologie"}}, "aggs": {"m": {"terms": {
        "field": "dispositif_id", "size": 20, "order": {"spo2": "asc"}}, "aggs": {
        "spo2": {"avg": {"field": "spo2"}}, "alerte": {"filter": {"term": {"statut": "alerte"}}}}}}})
    b = r["aggregations"]["m"]["buckets"]
    for x in b[:4]:
        print(f"   {x['key']:<12} SpO2 moyenne {x['spo2']['value']:.2f}   {x['doc_count']:>4} mesures   "
              f"{100 * x['alerte']['doc_count'] / x['doc_count']:5.1f} % en alerte")
    autres = [x for x in b if x["key"] != MONITEUR_DEFAILLANT]
    print(f"   ... moyenne des {len(autres)} autres moniteurs : "
          f"{sum(x['spo2']['value'] * x['doc_count'] for x in autres) / sum(x['doc_count'] for x in autres):.2f}")
    print("\nÉtape 2 - Spark batch (A3, score z « en laissant de côté ») réindexé dans " + IDX_MON)
    r = chercher(IDX_MON, {"size": 3, "sort": [{"z": "asc"}]})
    for h in r["hits"]["hits"]:
        s = h["_source"]
        print(f"   {s['dispositif_id']:<12} écart {s['ecart']:+.2f} points   z = {s['z']:.2f}   "
              f"suspect : {'OUI' if s['suspect'] else 'non'}")
    print("\nÉtape 3 - Spark Structured Streaming (flux du 8 octobre) : le défaut persiste-t-il ?")
    r = chercher(IDX_FEN, {"size": 0, "query": {"term": {"type": "moniteur"}}, "aggs": {"m": {"terms": {
        "field": "dispositif_id", "size": 3, "order": {"al": "desc"}}, "aggs": {
        "al": {"sum": {"field": "nb_alarmes_techniques"}}, "mes": {"sum": {"field": "nb_mesures"}},
        "spo2": {"avg": {"field": "spo2_moy"}}}}}})
    for x in r["aggregations"]["m"]["buckets"]:
        print(f"   {x['key']:<12} {int(x['al']['value']):>4} alarmes techniques   {int(x['mes']['value']):>4} mesures"
              f"   SpO2 moyenne des fenêtres {x['spo2']['value']:.1f}")
    print("\nÉtape 4 - GraphX (arêtes SURVEILLE_PAR) : quels patients ont été mesurés par ce moniteur ?")
    r = chercher(IDX_PAT, {"size": 100, "query": {"term": {"moniteur_defaillant": True}},
                           "sort": [{"present_dans_flux": "desc"}, {"patient_id": "asc"}],
                           "_source": ["patient_id", "chambre", "present_dans_flux", "alertes_flux"]})
    h = [x["_source"] for x in r["hits"]["hits"]]
    encore = [x for x in h if x["present_dans_flux"]]
    print(f"   {len(h)} patients surveillés par {MONITEUR_DEFAILLANT}, dont {len(encore)} encore hospitalisés le 8 "
          f"octobre (présents dans le flux)")
    print("   À recontrôler en priorité : " + ", ".join(f"{x['patient_id']} ({x['chambre']})" for x in encore[:8]) +
          (" ..." if len(encore) > 8 else ""))
    print("\nRésultat : retirer MON-PNE-07, recontrôler la SpO2 des patients ci-dessus avec un autre appareil, "
          "et corriger le taux d'alerte de la Pneumologie (14,4 % avec le moniteur, 6,9 % sans).")


def s2():
    titre("SCÉNARIO 2 - Suspicion d'infection : qui dépister, et dans quel ordre ?")
    print("Étape 1 - Elasticsearch : patients avec le plus de mesures fébriles (alerte « fievre »)")
    r = chercher(IDX_MES, {"size": 0, "query": {"term": {"alertes": "fievre"}}, "aggs": {"p": {"terms": {
        "field": "patient_id", "size": 3}, "aggs": {"s": {"terms": {"field": "service", "size": 1}},
                                                    "c": {"terms": {"field": "chambre", "size": 1}}}}}})
    for x in r["aggregations"]["p"]["buckets"]:
        print(f"   {x['key']}  {x['doc_count']} mesures fébriles  {x['s']['buckets'][0]['key']}  "
              f"chambre {x['c']['buckets'][0]['key']}")
    cas = r["aggregations"]["p"]["buckets"][0]["key"]
    r = chercher(IDX_MES, {"size": 10, "query": {"bool": {"filter": [{"term": {"patient_id": cas}},
                                                                     {"term": {"alertes": "fievre"}}]}},
                           "_source": ["horodatage", "temperature", "commentaire_soignant"],
                           "sort": [{"horodatage": "asc"}]})
    print(f"   Mesures fébriles de {cas} :")
    for h in r["hits"]["hits"]:
        s = h["_source"]
        com = f"  « {s['commentaire_soignant']} »" if s.get("commentaire_soignant") else ""
        print(f"      {s['horodatage'][:16].replace('T', ' ')}  {s['temperature']} °C{com}")
    print(f"\nÉtape 2 - GraphX (ShortestPaths sur les arêtes CONTACT) : patients exposés au cas index {cas}")
    r = chercher(IDX_PAT, {"size": 50, "query": {"range": {"distance_cas_index": {"gte": 0}}},
                           "sort": [{"distance_cas_index": "asc"}, {"recouvrement_h": {"order": "desc",
                                                                                         "missing": "_last"}}]})
    h = [x["_source"] for x in r["hits"]["hits"]]
    par = collections.Counter(x["distance_cas_index"] for x in h)
    print("   " + " | ".join(f"distance {k} : {v} patient(s)" for k, v in sorted(par.items())))
    print("\nÉtape 3 - Streaming : ces patients sont-ils encore hospitalisés le 8 octobre, et en alerte ?")
    print(f"   {'patient':<11}{'distance':>9}{'chambre':>9}{'cohab. (h)':>12}{'dans le flux':>14}{'alertes flux':>14}")
    for x in h:
        rec = f"{x['recouvrement_h']:.1f}" if x.get("recouvrement_h") is not None else "-"
        print(f"   {x['patient_id']:<11}{x['distance_cas_index']:>9}{x['chambre']:>9}{rec:>12}"
              f"{('oui' if x['present_dans_flux'] else 'non'):>14}{x['alertes_flux']:>14}")
    prio = [x for x in h if x["distance_cas_index"] >= 1 and x["present_dans_flux"]]
    print(f"\nRésultat : dépister d'abord les {sum(1 for x in h if x['distance_cas_index'] == 1)} contacts directs, "
          f"puis les patients de niveau 2 ; {len(prio)} contacts sont encore hospitalisés et à isoler en priorité : "
          + (", ".join(x["patient_id"] for x in prio) or "aucun"))


# ============================================================================ verifier
def cmd_verifier(a):
    os.makedirs(SORTIE, exist_ok=True)
    c = collections.OrderedDict()
    titre("Validation globale du projet")
    _, h = es("GET", "/_cluster/health")
    c["elasticsearch_cluster_vert_2_noeuds"] = h["status"] == "green" and h["number_of_nodes"] == 2
    code, s = http("GET", KIBANA + "/api/status")
    c["kibana_disponible"] = code == 200 and s.get("status", {}).get("overall", {}).get("level") == "available"
    man = json.load(open(MANIFESTE, encoding="utf-8")) if os.path.exists(MANIFESTE) else None
    nm, nr = compte(IDX_MES), compte(IDX_REJ)
    if man:
        att = man["resultats_attendus_ingestion"]
        c["ingestion_mesures_egal_manifeste"] = nm == att["documents_indexes"]
        c["ingestion_rejets_egal_manifeste"] = nr == att["rejets_qualite"]
        c["aucune_perte_lus_egal_indexes_plus_rejets_plus_doublons"] = (
            nm + nr + att.get("doublons_refuses", 0) == att.get("evenements_lus_par_logstash", 0) - att.get("entete_ignoree", 0))
    _, m = es("GET", f"/{IDX_MES}/_mapping")
    props = next(iter(m.values()))["mappings"]["properties"]
    c["mapping_types_explicites"] = props["horodatage"]["type"] == "date" and props["service"]["type"] == "keyword" \
        and props["commentaire_soignant"]["type"] == "text"
    r = chercher(IDX_MES, {"size": 0, "aggs": {"p": {"terms": {"field": "patient_id", "size": 10000}}}})
    patients_es = len(r["aggregations"]["p"]["buckets"])
    # résultats Spark
    bb = json.load(open(trouver("resultats/batch/bilan_batch.json"), encoding="utf-8"))
    c["spark_batch_5_controles"] = all(bb["controles"].values())
    c["spark_batch_mesures_egal_elasticsearch"] = bb["mesures"] == nm and bb["rejets"] == nr
    bs = json.load(open(trouver("resultats/streaming/bilan_streaming.json"), encoding="utf-8"))
    ps = bs["produits"]["par_statut"]
    cs = bs["controles"]
    c["streaming_lots_continus_lignes_lues_une_fois"] = cs["lots_continus_sans_doublon"] and \
        cs["toutes_les_lignes_lues_une_fois"]
    c["streaming_invalides_conformes"] = cs["invalides_conformes"]
    c["streaming_fenetres_conformes"] = cs["fenetres_service_conformes"] and cs["fenetres_moniteur_conformes"]
    c["streaming_retards_de_plus_de_30_min_exclus"] = bs["resultats"].get("evenements_dans_fenetres") == \
        ps.get("valide", 0) + ps.get("tardif_accepte", 0)
    c["streaming_reprise_depuis_checkpoint"] = any(e.get("reprise") for e in bs.get("executions", []))
    bg = json.load(open(trouver("resultats/graphe/bilan_graphx.json"), encoding="utf-8"))
    c["graphx_seuils_500_2000_et_controles"] = bg["sommets"] >= 500 and bg["aretes"] >= 2000 and \
        all(bg["controles"].values())
    c["graphx_patients_egal_elasticsearch"] = bg["sommets_par_type"].get("patient") == patients_es
    # index de résultats et Kibana
    nmo, nfe, npa = compte(IDX_MON), compte(IDX_FEN), compte(IDX_PAT)
    c["resultats_spark_reindexes"] = nmo == 60 and npa == patients_es and \
        nfe == bs["resultats"]["fenetres_service"] + bs["resultats"]["fenetres_moniteur"]
    code, f = http("GET", KIBANA + "/api/saved_objects/_find?type=dashboard&search=Projet*&search_fields=title")
    tdb = [x["attributes"]["title"] for x in f.get("saved_objects", [])] if code == 200 else []
    code, f = http("GET", KIBANA + "/api/saved_objects/_find?type=lens&per_page=100")
    nlens = sum(1 for x in f.get("saved_objects", []) if x["attributes"]["title"].startswith(
        ("KPI", "Taux", "Alertes", "SpO2", "Répartition", "Types", "Rejets", "Moniteurs", "Streaming", "GraphX"))) \
        if code == 200 else 0
    c["kibana_2_tableaux_de_bord_et_visualisations"] = len(tdb) >= 2 and nlens >= 19
    # cohérence entre composantes
    r = chercher(IDX_MES, {"size": 0, "aggs": {"m": {"terms": {"field": "dispositif_id", "size": 1,
                                                                "order": {"s": "asc"}},
                                                      "aggs": {"s": {"avg": {"field": "spo2"}}}}}})
    plus_bas_es = r["aggregations"]["m"]["buckets"][0]["key"]
    r = chercher(IDX_MON, {"size": 10, "query": {"term": {"suspect": True}}})
    suspects = [x["_source"]["dispositif_id"] for x in r["hits"]["hits"]]
    r = chercher(IDX_FEN, {"size": 0, "query": {"term": {"type": "moniteur"}}, "aggs": {"m": {"terms": {
        "field": "dispositif_id", "size": 1, "order": {"a": "desc"}}, "aggs": {"a": {"sum": {
            "field": "nb_alarmes_techniques"}}}}}})
    plus_alarmes = r["aggregations"]["m"]["buckets"][0]["key"]
    r = chercher(IDX_PAT, {"size": 0, "query": {"term": {"moniteur_defaillant": True}}})
    c["meme_moniteur_defaillant_es_batch_streaming"] = plus_bas_es == plus_alarmes == MONITEUR_DEFAILLANT and \
        suspects == [MONITEUR_DEFAILLANT]
    c["graphe_patients_du_moniteur_defaillant"] = r["hits"]["total"]["value"] == \
        bg.get("moniteur_defaillant", {}).get("patients")
    r = chercher(IDX_MES, {"size": 0, "aggs": {"s": {"terms": {"field": "service", "size": 6}, "aggs": {
        "a": {"filter": {"term": {"statut": "alerte"}}}}}}})
    taux_es = {b["key"]: round(100 * b["a"]["doc_count"] / b["doc_count"], 1) for b in r["aggregations"]["s"]["buckets"]}
    taux_spark = {x["service"]: float(x["pct_alerte"]) for x in bb["A1"]}
    c["taux_alerte_identiques_elasticsearch_et_spark"] = all(abs(taux_es[k] - taux_spark[k]) < 0.11 for k in taux_spark)
    for k, v in c.items():
        print(f"{ok(v)} {k}")
    n = sum(c.values())
    print(f"\n{n}/{len(c)} contrôles conformes")
    with open(os.path.join(SORTIE, "verification_finale.json"), "w", encoding="utf-8") as f:
        json.dump({"date": dt.datetime.now().astimezone().isoformat(timespec="seconds"), "controles": c,
                   "comptes": {IDX_MES: nm, IDX_REJ: nr, IDX_MON: nmo, IDX_FEN: nfe, IDX_PAT: npa,
                               "patients_distincts_es": patients_es},
                   "taux_alerte_es": taux_es, "taux_alerte_spark": taux_spark, "tableaux_de_bord": tdb},
                  f, ensure_ascii=False, indent=2)
    print(f"Rapport : {SORTIE}/verification_finale.json")


# ============================================================================ démonstration de l'ingestion
IDX_DEMO_MES, IDX_DEMO_REJ = "sante-demo-mesures", "sante-demo-rejets"
DOSSIER_DEMO = "/opt/sante/tp5/donnees/demo"


def cmd_demo_ingestion(a):
    """Rejoue toute la chaîne d'ingestion sur un NOUVEAU lot, dans deux index séparés : les index du
    projet (sante-mesures-50k, sante-rejets-50k) et les tableaux de bord ne sont pas touchés."""
    if os.geteuid() != 0:
        sys.exit("Lancer avec sudo : sudo python3 ~/final/code/Integration/final.py demo-ingestion")
    import importlib.util
    maison = os.path.expanduser("~" + os.environ.get("SUDO_USER", "student"))
    spec = importlib.util.spec_from_file_location("tp5", os.path.join(maison, "tp5", "outils", "tp5.py"))
    tp5 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tp5)

    titre(f"1/4 Génération d'un nouveau lot synthétique ({a.nb} mesures, graine {a.graine})")
    generateur = os.path.join(os.path.dirname(ICI), "Data_Generation", "generer_donnees.py")
    subprocess.run([sys.executable, generateur, "--nb", str(a.nb), "--graine", str(a.graine),
                    "--sortie", DOSSIER_DEMO], check=True)
    subprocess.run(["chmod", "-R", "a+rX", DOSSIER_DEMO])
    with open(f"{DOSSIER_DEMO}/manifeste_generation.json", encoding="utf-8") as f:
        att = json.load(f)["resultats_attendus_ingestion"]

    titre("2/4 Index de démonstration créés avec les mappings explicites du projet")
    tp5.supprimer_index(IDX_DEMO_MES, IDX_DEMO_REJ)
    tp5.creer_index(IDX_DEMO_MES, "mesures")
    tp5.creer_index(IDX_DEMO_REJ, "rejets")
    tp5.attendre_sante(f"{IDX_DEMO_MES},{IDX_DEMO_REJ}", "green", 120)
    print(f"   {IDX_DEMO_MES} (mapping_sante-mesures-v2.json) et {IDX_DEMO_REJ} (mapping_sante-rejets-v2.json)")

    titre("3/4 Ingestion par le pipeline Logstash fiabilisé (sante-v2 : contrôle qualité, doublons, DLQ)")
    tp5.LOTS["demo"] = DOSSIER_DEMO
    preuve = tp5.ingerer(argparse.Namespace(
        lot="demo", exec_id="demo-video", reset_sincedb=True, panne="aucune", optim_index=False,
        idx_mesures=IDX_DEMO_MES, idx_rejets=IDX_DEMO_REJ, delai=600, workers=2, batch=1000))

    titre("4/4 Contrôle : les données dans Elasticsearch correspondent-elles au lot produit ?")
    es("POST", f"/{IDX_DEMO_MES},{IDX_DEMO_REJ}/_refresh")
    n_mes, n_rej = compte(IDX_DEMO_MES), compte(IDX_DEMO_REJ)
    _, r = es("POST", f"/{IDX_DEMO_MES}/_search", {"size": 0, "aggs": {
        "ids": {"cardinality": {"field": "mesure_id", "precision_threshold": 40000}},
        "alerte": {"filter": {"term": {"statut": "alerte"}}}}})
    distincts = r["aggregations"]["ids"]["value"]
    lignes = [("lignes lues par Logstash", preuve.get("lus_total"), att["evenements_lus_par_logstash"]),
              ("mesures indexées", n_mes, att["documents_indexes"]),
              ("lignes rejetées (qualité)", n_rej, att["rejets_qualite"]),
              ("doublons refusés (409)", preuve.get("doublons_409_total"), att["doublons_refuses"]),
              ("mesure_id distincts = mesures indexées", distincts, n_mes)]
    print(f"   {'contrôle':40} {'obtenu':>8} {'attendu':>8}")
    tout = True
    for nom, obtenu, attendu in lignes:
        bon = obtenu == attendu
        tout &= bon
        print(f"   {nom:40} {obtenu!s:>8} {attendu!s:>8}   {ok(bon)}")
    print(f"   (en-tête du CSV ignoré : {att['entete_ignoree']} ligne ; mesures en alerte : "
          f"{r['aggregations']['alerte']['doc_count']})")
    _, rj = es("POST", f"/{IDX_DEMO_REJ}/_search", {"size": 1, "aggs": {
        "c": {"terms": {"field": "categorie_anomalie"}}}, "_source": ["mesure_id", "motifs_rejet", "ligne_brute"]})
    print("   Rejets par catégorie : " + ", ".join(f"{b['key']} {b['doc_count']}"
                                                    for b in rj["aggregations"]["c"]["buckets"]))
    if rj["hits"]["hits"]:
        x = rj["hits"]["hits"][0]["_source"]
        print(f"   Exemple de rejet : {x.get('mesure_id')} motif {x.get('motifs_rejet')}")
        print(f"      ligne brute : {str(x.get('ligne_brute'))[:110]}")
    print(f"\nRésultat : {'CONFORME, aucune ligne perdue ni dupliquée' if tout else 'ÉCART à analyser'}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = p.add_subparsers(dest="cmd", required=True)
    sp.add_parser("etat").set_defaults(f=cmd_etat)
    sp.add_parser("resultats").set_defaults(f=cmd_resultats)
    k = sp.add_parser("kibana")
    k.add_argument("--fichier")
    k.set_defaults(f=cmd_kibana)
    sp.add_parser("requetes").set_defaults(f=cmd_requetes)
    sp.add_parser("scenarios").set_defaults(f=cmd_scenarios)
    sp.add_parser("verifier").set_defaults(f=cmd_verifier)
    d = sp.add_parser("demo-ingestion")
    d.add_argument("--nb", type=int, default=3000)
    d.add_argument("--graine", type=int, default=2027)
    d.set_defaults(f=cmd_demo_ingestion)
    a = p.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
