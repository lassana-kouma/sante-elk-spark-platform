#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TP6 - Préparation des données historiques sur ELK-01 (SOMDA / KOUMA)

Le lot de 50 000 mesures du TP5 (dont les 6 000 du TP4) passe dans le pipeline Logstash fiabilisé
(configuration finale du TP5) vers deux index dédiés, puis il est exporté pour Spark.

  sudo python3 ~/tp6/outils/tp6_elk.py preparer     # index sante-mesures-50k / sante-rejets-50k + ingestion
  sudo python3 ~/tp6/outils/tp6_elk.py exporter     # export JSON Lines vers /opt/sante/tp6/export
  sudo python3 ~/tp6/outils/tp6_elk.py verifier     # comptes et comparaison au manifeste

Bibliothèque standard uniquement. S'appuie sur l'outil du TP5 (~/tp5/outils/tp5.py).
"""
import json
import os
import shutil
import subprocess
import sys
import urllib.error
import urllib.request

ES = os.environ.get("ES", "http://elk-01:9200")
TP5 = "/home/student/tp5"
MANIFESTE_50K = "/opt/sante/tp5/donnees/50k/manifeste_generation.json"
IDX_MES, IDX_REJ = "sante-mesures-50k", "sante-rejets-50k"
EXPORT = "/opt/sante/tp6/export"


def es(methode, chemin, corps=None, tolerer=()):
    data = json.dumps(corps).encode() if corps is not None else None
    req = urllib.request.Request(ES + chemin, data=data, method=methode,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            t = r.read().decode()
            return json.loads(t) if t.strip().startswith(("{", "[")) else t
    except urllib.error.HTTPError as e:
        t = e.read().decode("utf-8", "replace")
        if e.code in tolerer:
            return json.loads(t) if t.startswith("{") else {"status": e.code}
        raise SystemExit(f"Erreur Elasticsearch {e.code} sur {methode} {chemin} : {t[:300]}")


def compte(index):
    es("POST", f"/{index}/_refresh", tolerer=(404,))
    return es("GET", f"/{index}/_count", tolerer=(404,)).get("count", 0)


def preparer(_):
    if os.geteuid() != 0:
        raise SystemExit("Lancer avec sudo.")
    for idx, fic in ((IDX_MES, "mapping_sante-mesures-v2.json"), (IDX_REJ, "mapping_sante-rejets-v2.json")):
        es("DELETE", f"/{idx}?ignore_unavailable=true", tolerer=(404,))
        with open(f"{TP5}/elasticsearch/{fic}", encoding="utf-8") as f:
            es("PUT", f"/{idx}", json.load(f))
        print(f"   Index {idx} créé avec le mapping {fic}")
    es("GET", f"/_cluster/health/{IDX_MES},{IDX_REJ}?wait_for_status=green&timeout=60s")
    print("== Ingestion du lot de 50 000 mesures par le pipeline fiabilisé du TP5 (environ 7 minutes)")
    r = subprocess.run([sys.executable, f"{TP5}/outils/tp5.py", "ingerer", "--exec-id", "tp6-historique",
                        "--lot", "50k", "--reset-sincedb", "--optim-index", "--workers", "2", "--batch", "1000",
                        "--idx-mesures", IDX_MES, "--idx-rejets", IDX_REJ])
    if r.returncode != 0:
        raise SystemExit("L'ingestion a échoué : voir le message ci-dessus.")
    verifier(None)


def verifier(_):
    with open(MANIFESTE_50K, encoding="utf-8") as f:
        att = json.load(f)["resultats_attendus_ingestion"]
    n_mes, n_rej = compte(IDX_MES), compte(IDX_REJ)
    ok = n_mes == att["documents_indexes"] and n_rej == att["rejets_qualite"]
    print(f"== {IDX_MES} : {n_mes} (attendu {att['documents_indexes']}) ; {IDX_REJ} : {n_rej} "
          f"(attendu {att['rejets_qualite']}) -> {'CONFORME' if ok else 'ECART'}")
    return ok


def scroll(index, sortie):
    n = 0
    r = es("POST", f"/{index}/_search?scroll=2m", {"size": 5000, "sort": ["_doc"]})
    with open(sortie, "w", encoding="utf-8") as f:
        while r["hits"]["hits"]:
            for h in r["hits"]["hits"]:
                f.write(json.dumps(h["_source"], ensure_ascii=False) + "\n")
                n += 1
            r = es("POST", "/_search/scroll", {"scroll": "2m", "scroll_id": r["_scroll_id"]})
    es("DELETE", "/_search/scroll", {"scroll_id": r["_scroll_id"]}, tolerer=(404,))
    os.chmod(sortie, 0o644)
    return n


def exporter(_):
    os.makedirs(EXPORT, exist_ok=True)
    n1 = scroll(IDX_MES, f"{EXPORT}/mesures_50k.jsonl")
    n2 = scroll(IDX_REJ, f"{EXPORT}/rejets_50k.jsonl")
    shutil.copy(MANIFESTE_50K, f"{EXPORT}/manifeste_50k.json")
    os.chmod(f"{EXPORT}/manifeste_50k.json", 0o644)
    print(f"== Export : {n1} mesures -> {EXPORT}/mesures_50k.jsonl ; {n2} rejets -> {EXPORT}/rejets_50k.jsonl")
    print(f"   Copie vers SPARK-01 : scp {EXPORT}/* student@spark-01:~/tp6/travail/historique/")


if __name__ == "__main__":
    cmds = {"preparer": preparer, "exporter": exporter, "verifier": verifier}
    if len(sys.argv) != 2 or sys.argv[1] not in cmds:
        raise SystemExit("Usage : sudo python3 tp6_elk.py preparer|exporter|verifier")
    cmds[sys.argv[1]](None)
