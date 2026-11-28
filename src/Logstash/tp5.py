#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TP5 (Jalon 3) - Outil d'exécution, de mesure et de vérification de la chaîne d'ingestion
Binôme : SOMDA Mwingoum Yanis Fadel - KOUMA Lassana

A lancer sur ELK-01 avec sudo (Logstash est démarré sous l'utilisateur logstash) :

  sudo python3 ~/tp5/outils/tp5.py installer            # dossiers, configurations, données 25k / 50k
  sudo python3 ~/tp5/outils/tp5.py index [--reset]      # index v2, alias, index attente et perf
  sudo python3 ~/tp5/outils/tp5.py mesurer --config initial ...   # exécutions mesurées
  sudo python3 ~/tp5/outils/tp5.py comparer             # tableau comparatif des mesures
  sudo python3 ~/tp5/outils/tp5.py ingerer --exec-id exec-1 --reset-sincedb   # ingestion v2
  sudo python3 ~/tp5/outils/tp5.py scenario reexecution|interruption|panne-es|dlq
  sudo python3 ~/tp5/outils/tp5.py reprendre-attente    # reprise des événements en attente
  sudo python3 ~/tp5/outils/tp5.py bilan                # bilan chiffré final
  sudo python3 ~/tp5/outils/tp5.py exporter             # export JSON pour Spark

Bibliothèque standard Python uniquement. Toutes les mesures sont réelles : elles sont lues
dans l'API de Logstash (port 9600) et dans Elasticsearch, puis enregistrées dans
/opt/sante/tp5/mesures/resultats.csv et dans l'index sante-perf.
"""
import argparse
import csv
import datetime as dt
import json
import os
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request

# --------------------------------------------------------------------------- constantes
PROJET = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # ~/tp5
BASE = "/opt/sante/tp5"
ES = os.environ.get("ES", "http://elk-01:9200")
API_LS = "http://127.0.0.1:9600"
LS_BIN = "/usr/share/logstash/bin/logstash"
LOTS = {"25k": f"{BASE}/donnees/25k", "50k": f"{BASE}/donnees/50k", "test": f"{BASE}/donnees/test"}
CONF = {"initial": f"{BASE}/conf/initial/sante-ingestion-initial.conf",
        "v2": f"{BASE}/conf/v2/sante-ingestion-v2.conf"}
SCRIPT = {"initial": f"{BASE}/conf/initial/controle_qualite.rb",
          "v2": f"{BASE}/conf/v2/controle_qualite_v2.rb"}
SETTINGS_V2 = f"{BASE}/settings/v2"
SETTINGS_BENCH = f"{BASE}/settings/bench"
DATA_V2 = "/var/lib/logstash-v2"
DATA_BENCH = "/var/lib/logstash-bench"
LOGS = "/var/log/logstash-tp5"
MESURES = f"{BASE}/mesures"
PREUVES = f"{BASE}/preuves"
EXPORT = f"{BASE}/export"
SINCEDB_V2 = f"{DATA_V2}/sincedb_sante"
TRAITES_V2 = f"{LOGS}/fichiers_traites.log"
INDEX = {"mesures": "sante-mesures-v2", "rejets": "sante-rejets-v2", "attente": "sante-attente-v1",
         "perf": "sante-perf-v1"}
ALIAS = {"mesures": "sante-mesures", "rejets": "sante-rejets", "attente": "sante-attente"}
MAPPING = {"mesures": "mapping_sante-mesures-v2.json", "rejets": "mapping_sante-rejets-v2.json",
           "attente": "mapping_sante-attente-v1.json", "perf": "mapping_sante-perf-v1.json"}
COLONNES_CSV = ["date", "configuration", "execution", "pipeline", "lot", "workers", "batch_size",
                "queue", "refresh_interval", "replicas", "lignes", "evenements_lus", "duree_s",
                "debit_evt_s", "indexes", "rejets", "doublons_409", "erreurs_dlq", "conforme",
                "memoire_dispo_mo", "vcpu", "charge_1min", "cpu_logstash_moy_pct", "cpu_logstash_max_pct",
                "heap_logstash_max_mo"]


def info(msg):
    print(msg, flush=True)


def maintenant():
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


# --------------------------------------------------------------------------- Elasticsearch
def es(methode, chemin, corps=None, tolerer=()):
    """Appel REST ; renvoie le JSON. Les codes HTTP listés dans 'tolerer' ne lèvent pas d'erreur."""
    data = None
    if corps is not None:
        data = (corps if isinstance(corps, str) else json.dumps(corps)).encode("utf-8")
    req = urllib.request.Request(ES + chemin, data=data, method=methode,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            txt = r.read().decode("utf-8")
            return json.loads(txt) if txt.strip().startswith(("{", "[")) else txt
    except urllib.error.HTTPError as e:
        txt = e.read().decode("utf-8", "replace")
        if e.code in tolerer:
            try:
                return json.loads(txt)
            except ValueError:
                return {"status": e.code}
        raise SystemExit(f"Erreur Elasticsearch {e.code} sur {methode} {chemin} : {txt[:400]}")


def es_disponible():
    try:
        with urllib.request.urlopen(ES + "/_cluster/health", timeout=5) as r:
            return json.load(r).get("status")
    except Exception:
        return None


def attendre_sante(indices, statut="green", delai=120):
    r = es("GET", f"/_cluster/health/{indices}?wait_for_status={statut}&timeout={delai}s", tolerer=(408,))
    return r.get("status")


def mapping_fichier(cle):
    with open(os.path.join(PROJET, "elasticsearch", MAPPING[cle]), encoding="utf-8") as f:
        return json.load(f)


def creer_index(nom, cle, replicas=None, refresh=None):
    corps = mapping_fichier(cle)
    if replicas is not None:
        corps["settings"]["number_of_replicas"] = int(replicas)
    if refresh is not None:
        corps["settings"]["refresh_interval"] = refresh
    es("PUT", f"/{nom}", corps)


def supprimer_index(*noms):
    for n in noms:
        es("DELETE", f"/{n}?ignore_unavailable=true", tolerer=(404,))


def index_existe(nom):
    r = es("GET", f"/_cat/indices/{nom}?format=json", tolerer=(404,))
    return isinstance(r, list) and len(r) > 0


def poser_alias(alias, index):
    actions = [{"remove": {"index": "*", "alias": alias, "must_exist": False}},
               {"add": {"index": index, "alias": alias, "is_write_index": True}}]
    r = es("POST", "/_aliases", {"actions": actions}, tolerer=(400, 404))
    if r.get("acknowledged") is not True:          # versions sans must_exist : on recommence sans remove
        es("POST", "/_aliases", {"actions": [actions[1]]})


def compte(index, requete=None):
    es("POST", f"/{index}/_refresh", tolerer=(404,))
    corps = {"query": requete} if requete else None
    r = es("POST" if corps else "GET", f"/{index}/_count", corps, tolerer=(404,))
    return r.get("count", 0)


def index_reel(alias):
    r = es("GET", f"/_alias/{alias}", tolerer=(404,))
    return list(r.keys())[0] if isinstance(r, dict) and r and "error" not in r else alias


def reglages_index(index, refresh=None, replicas=None):
    s = {}
    if refresh is not None:
        s["refresh_interval"] = refresh
    if replicas is not None:
        s["number_of_replicas"] = int(replicas)
    if s:
        es("PUT", f"/{index}/_settings", {"index": s})


def termes(index, champ, taille=20):
    r = es("POST", f"/{index}/_search", {"size": 0, "aggs": {"t": {"terms": {"field": champ, "size": taille}}}},
           tolerer=(404,))
    return {b["key"]: b["doc_count"] for b in r.get("aggregations", {}).get("t", {}).get("buckets", [])}


def cardinalite(index, champ):
    r = es("POST", f"/{index}/_search",
           {"size": 0, "aggs": {"c": {"cardinality": {"field": champ, "precision_threshold": 40000}}}},
           tolerer=(404,))
    return r.get("aggregations", {}).get("c", {}).get("value", 0)


# --------------------------------------------------------------------------- Logstash
def stats_logstash(pipeline):
    try:
        with urllib.request.urlopen(f"{API_LS}/_node/stats/pipelines/{pipeline}", timeout=3) as r:
            return json.load(r)["pipelines"][pipeline]
    except Exception:
        return None


def logstash_en_cours():
    return subprocess.run(["pgrep", "-f", "org.logstash.Logstash"], capture_output=True).returncode == 0


def lancer_logstash(settings, env, journal, conf=None):
    variables = [f"{k}={v}" for k, v in env.items()]
    cmd = ["sudo", "-u", "logstash", "env"] + variables + [LS_BIN, "--path.settings", settings]
    if conf:
        cmd += ["-f", conf]
    os.makedirs(os.path.dirname(journal), exist_ok=True)
    f = open(journal, "w")
    info(f"   Lancement de Logstash (journal : {journal})")
    return subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, start_new_session=True)


def arreter_logstash(proc, brutal=False):
    sig = "-KILL" if brutal else "-TERM"
    subprocess.run(["pkill", sig, "-f", "org.logstash.Logstash"], capture_output=True)
    try:
        proc.wait(timeout=10 if brutal else 180)
    except subprocess.TimeoutExpired:
        subprocess.run(["pkill", "-KILL", "-f", "org.logstash.Logstash"], capture_output=True)
        proc.wait(timeout=30)
    for _ in range(30):                       # attendre la libération du port 9600
        if not logstash_en_cours():
            break
        time.sleep(1)


def plugin(st, ident):
    for p in st.get("plugins", {}).get("outputs", []):
        if p.get("id") == ident:
            return p
    return {}


def resume_stats(st):
    if not st:
        return {}
    ev = st.get("events", {})
    mes, rej = plugin(st, "es_mesures"), plugin(st, "es_rejets")
    doc = mes.get("documents", {})
    q = st.get("queue", {})
    return {"in": ev.get("in", 0), "out": ev.get("out", 0), "filtered": ev.get("filtered", 0),
            "es_mesures_recus": mes.get("events", {}).get("in", 0),
            "es_mesures_succes": doc.get("successes", 0),
            "doublons_409": doc.get("non_retryable_failures",
                                    max(0, mes.get("events", {}).get("in", 0) - doc.get("successes", 0)
                                        - doc.get("dlq_routed", 0))),
            "dlq": doc.get("dlq_routed", 0) + rej.get("documents", {}).get("dlq_routed", 0),
            "es_rejets": rej.get("events", {}).get("out", 0),
            "queue_type": q.get("type"), "queue_evenements": q.get("events_count", q.get("events", 0))}


def fichier_termine(journal_traites, fichier):
    try:
        with open(journal_traites, encoding="utf-8") as f:
            return any(l.strip() == fichier for l in f)
    except OSError:
        return False


def ressources_logstash():
    """CPU (%) et mémoire JVM utilisée (Mo) du processus Logstash, lus dans son API."""
    try:
        with urllib.request.urlopen(f"{API_LS}/_node/stats/process,jvm", timeout=3) as r:
            d = json.load(r)
        return d["process"]["cpu"]["percent"], d["jvm"]["mem"]["heap_used_in_bytes"] // (1024 * 1024)
    except Exception:
        return None


RESSOURCES = {"cpu": [], "heap": []}


def resume_ressources():
    cpu, heap = RESSOURCES["cpu"], RESSOURCES["heap"]
    return {"cpu_logstash_moy_pct": round(statistics.mean(cpu), 1) if cpu else None,
            "cpu_logstash_max_pct": max(cpu) if cpu else None,
            "heap_logstash_max_mo": max(heap) if heap else None}


def attendre_fin(pipeline, fichier, journal_traites, proc, delai=1800, pendant=None, deja_lu=False):
    """Attend la fin du traitement d'un fichier. Renvoie (t_debut, t_fin, stats, statut).
    t_debut : premier événement lu ; t_fin : dernier événement sorti (temps du démarrage
    de la JVM exclu). 'pendant' est appelé à chaque relevé (injection de pannes).
    deja_lu : le fichier figure déjà comme lu (sincedb conservé) ; on vérifie alors
    pendant 15 s que Logstash ne relit rien."""
    t0 = time.time()
    t_debut = t_fin = None
    dernier_out, stable, tick = -1, 0, 0
    st = None
    RESSOURCES["cpu"].clear(); RESSOURCES["heap"].clear()
    while time.time() - t0 < delai:
        tick += 1
        if proc.poll() is not None:
            return t_debut, t_fin, st, "logstash_arrete"
        st = stats_logstash(pipeline)
        if st:
            ev = st.get("events", {})
            n_in, n_out = ev.get("in", 0), ev.get("out", 0)
            if t_debut is None and n_in > 0:
                t_debut = time.time()
            if n_out != dernier_out:
                dernier_out, stable = n_out, 0
                if n_out > 0:
                    t_fin = time.time()
            else:
                stable += 1
            q = st.get("queue", {})
            q_vide = q.get("events_count", q.get("events", 0)) in (0, None)
            if t_debut is not None and tick % 4 == 0:      # une mesure de ressources par seconde
                res = ressources_logstash()
                if res:
                    RESSOURCES["cpu"].append(res[0]); RESSOURCES["heap"].append(res[1])
            if pendant:
                action = pendant(st)
                if action == "stop":
                    return t_debut, t_fin, st, "interrompu"
            if deja_lu and n_in == 0 and stable >= 60:
                return t_debut, t_fin, st, "rien_a_relire"
            # Fin : fichier entièrement lu, file vide, plus rien en transit (l'en-tête est
            # supprimée par le filtre drop, d'où l'écart de 1 ; après une reprise, des
            # événements rejoués depuis la file persistante peuvent rendre out > in).
            if (fichier_termine(journal_traites, fichier) and q_vide and n_in - n_out <= 1
                    and n_out > 0 and stable >= 8):
                return t_debut, t_fin, st, "termine"
        time.sleep(0.25)
    return t_debut, t_fin, st, "delai_depasse"


# --------------------------------------------------------------------------- système
def conditions():
    mem = 0
    with open("/proc/meminfo") as f:
        for l in f:
            if l.startswith("MemAvailable"):
                mem = int(l.split()[1]) // 1024
    return {"memoire_dispo_mo": mem, "vcpu": os.cpu_count(), "charge_1min": round(os.getloadavg()[0], 2)}


def preparer_dossier(chemin, proprietaire="logstash"):
    os.makedirs(chemin, exist_ok=True)
    shutil.chown(chemin, proprietaire, proprietaire)


def vider_dossier(chemin):
    if os.path.isdir(chemin):
        shutil.rmtree(chemin)
    preparer_dossier(chemin)


def manifeste(lot):
    with open(f"{LOTS[lot]}/manifeste_generation.json", encoding="utf-8") as f:
        return json.load(f)


def nb_lignes(fichier):
    with open(fichier, "rb") as f:
        return sum(1 for _ in f)


def exiger_root():
    if os.geteuid() != 0:
        raise SystemExit("Lancer avec sudo : sudo python3 ~/tp5/outils/tp5.py ...")


def sauver_preuve(nom, contenu):
    os.makedirs(PREUVES, exist_ok=True)
    chemin = f"{PREUVES}/{nom}.json"
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(contenu, f, ensure_ascii=False, indent=2)
    os.chmod(chemin, 0o644)
    info(f"   Preuve enregistrée : {chemin}")


def tableau(lignes, entetes):
    larg = [max(len(str(x)) for x in col) for col in zip(entetes, *lignes)]
    sep = "  "
    info(sep.join(str(e).ljust(w) for e, w in zip(entetes, larg)))
    info(sep.join("-" * w for w in larg))
    for l in lignes:
        info(sep.join(str(x).ljust(w) for x, w in zip(l, larg)))


# =========================================================================== commandes
def cmd_installer(a):
    exiger_root()
    info("== 1/4 Dossiers")
    for d in [BASE, f"{BASE}/conf/initial", f"{BASE}/conf/v2", SETTINGS_V2, SETTINGS_BENCH,
              MESURES, PREUVES, EXPORT, LOTS["test"]]:
        os.makedirs(d, exist_ok=True)
    for d in [DATA_V2, f"{DATA_V2}/dead_letter_queue", f"{DATA_V2}/dead_letter_queue/sante-v2",
              DATA_BENCH, LOGS, f"{LOGS}/bench"]:
        preparer_dossier(d)
    info("== 2/4 Configurations Logstash")
    copies = [("logstash/initial/sante-ingestion-initial.conf", CONF["initial"]),
              ("logstash/initial/controle_qualite.rb", SCRIPT["initial"]),
              ("logstash/v2/sante-ingestion-v2.conf", CONF["v2"]),
              ("logstash/v2/controle_qualite_v2.rb", SCRIPT["v2"]),
              ("logstash/v2/sante-dlq.conf", f"{BASE}/conf/v2/sante-dlq.conf"),
              ("logstash/v2/pipelines.yml", f"{SETTINGS_V2}/pipelines.yml"),
              ("logstash/v2/logstash.yml", f"{SETTINGS_V2}/logstash.yml"),
              ("tests/lot_test_dlq.csv", f"{LOTS['test']}/mesures_signes_vitaux.csv")]
    for src, dst in copies:
        shutil.copy(os.path.join(PROJET, src), dst)
        info(f"   {dst}")
    for d in (SETTINGS_V2, SETTINGS_BENCH):
        for f in ("jvm.options", "log4j2.properties"):
            shutil.copy(f"/etc/logstash/{f}", f"{d}/{f}")
    subprocess.run(["chmod", "-R", "a+rX", BASE])
    info("== 3/4 Données : lot initial du TP4 conservé à l'identique + extension synthétique (mêmes règles)")
    base = os.path.join(PROJET, "donnees", "tp4_initial")
    for lot, nb in (("25k", 25000), ("50k", 50000)):
        sortie = LOTS[lot]
        deja = False
        try:
            deja = manifeste(lot).get("composition") is not None
        except (OSError, ValueError):
            pass
        if deja and not a.regenerer:
            info(f"   Lot {lot} déjà présent ({sortie})")
        else:
            subprocess.run([sys.executable, os.path.join(PROJET, "generation", "generer_donnees.py"),
                            "--base", base, "--nb", str(nb), "--graine", "2026", "--taux-anomalies", "0.06",
                            "--taux-doublons", "0.02", "--sortie", sortie], check=True)
        subprocess.run(["chmod", "-R", "a+rX", sortie])
    with open(f"{LOTS['test']}/manifeste_generation.json", "w", encoding="utf-8") as f:
        json.dump({"lot": "test_dlq", "volumes": {"enregistrements_distincts": 5, "doublons_exacts": 0},
                   "fichier": {"lignes_totales": 6},
                   "resultats_attendus_ingestion": {"documents_indexes": 2, "rejets_qualite": 0,
                                                     "doublons_refuses": 0, "mis_en_attente": 3}}, f, indent=2)
    subprocess.run(["chmod", "-R", "a+rX", LOTS["test"]])
    info("== 4/4 Vérification")
    for lot in ("25k", "50k"):
        fic = f"{LOTS[lot]}/mesures_signes_vitaux.csv"
        sha = subprocess.run(["sha256sum", fic], capture_output=True, text=True).stdout.split()[0]
        m = manifeste(lot)
        c = m["composition"]
        info(f"   {lot} : dont lot initial TP4 {c['lot_initial_tp4']['identifiants']} (inchangé) "
             f"+ extension {c['extension_tp5']['identifiants']}")
        info(f"   {lot} : {nb_lignes(fic)} lignes, {m['volumes']['enregistrements_distincts']} mesures distinctes, "
             f"{m['volumes']['mesures_avec_anomalie']} anomalies, {m['volumes']['doublons_exacts']} doublons, "
             f"SHA-256 {sha[:12]}...")
    info("Installation terminée. Etape suivante : sudo python3 ~/tp5/outils/tp5.py index")


def cmd_index(a):
    if not es_disponible():
        raise SystemExit("Elasticsearch ne répond pas sur " + ES)
    for cle in ("mesures", "rejets"):
        nom = INDEX[cle]
        if a.reset or not index_existe(nom):
            supprimer_index(nom)
            creer_index(nom, cle)
            info(f"   Index {nom} créé (mapping {MAPPING[cle]})")
        poser_alias(ALIAS[cle], nom)
    if a.reset_attente or not index_existe(INDEX["attente"]):
        supprimer_index(INDEX["attente"])
        creer_index(INDEX["attente"], "attente")
        info(f"   Index {INDEX['attente']} créé")
    poser_alias(ALIAS["attente"], INDEX["attente"])
    if not index_existe(INDEX["perf"]):
        creer_index(INDEX["perf"], "perf")
        info(f"   Index {INDEX['perf']} créé")
    poser_alias("sante-perf", INDEX["perf"])
    attendre_sante("sante-*", "green", 60)
    info(es("GET", "/_cat/indices/sante-*?v&h=health,index,pri,rep,docs.count&s=index"))
    info(es("GET", "/_cat/aliases/sante-*?v&h=alias,index,is_write_index"))


# --------------------------------------------------------------------------- mesures
def ecrire_ligne_resultat(ligne):
    os.makedirs(MESURES, exist_ok=True)
    chemin = f"{MESURES}/resultats.csv"
    nouveau = not os.path.exists(chemin)
    with open(chemin, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLONNES_CSV)
        if nouveau:
            w.writeheader()
        w.writerow({k: ligne.get(k) for k in COLONNES_CSV})
    os.chmod(chemin, 0o644)
    if index_existe(INDEX["perf"]):
        doc = {k: ligne.get(k) for k in COLONNES_CSV}
        es("POST", f"/{INDEX['perf']}/_doc", doc)


def cmd_mesurer(a):
    exiger_root()
    if logstash_en_cours():
        raise SystemExit("Un Logstash tourne déjà : l'arrêter avant de mesurer.")
    if not es_disponible():
        raise SystemExit("Elasticsearch ne répond pas sur " + ES)
    fichier = f"{LOTS[a.lot]}/mesures_signes_vitaux.csv"
    m = manifeste(a.lot)
    lignes = nb_lignes(fichier)
    att = m["resultats_attendus_ingestion"]
    info(f"== Configuration '{a.config}' : pipeline {a.pipeline}, workers={a.workers}, batch={a.batch}, "
         f"queue={a.queue}, refresh={a.refresh}, replicas={a.replicas}, lot {a.lot} ({lignes} lignes), "
         f"{a.runs} exécution(s)")
    resultats = []
    for i in range(1, a.runs + 1):
        info(f"-- Exécution {i}/{a.runs}")
        supprimer_index("bench-mesures", "bench-rejets")
        creer_index("bench-mesures", "mesures", replicas=a.replicas, refresh=a.refresh)
        creer_index("bench-rejets", "rejets", replicas=a.replicas, refresh=a.refresh)
        attendre_sante("bench-mesures,bench-rejets", "green", 120)
        vider_dossier(DATA_BENCH)
        with open(f"{SETTINGS_BENCH}/logstash.yml", "w") as f:
            f.write(f"path.data: {DATA_BENCH}\npath.logs: {LOGS}/bench\n"
                    f"pipeline.workers: {a.workers}\npipeline.batch.size: {a.batch}\n"
                    f"queue.type: {a.queue}\ndead_letter_queue.enable: {'true' if a.pipeline == 'v2' else 'false'}\n"
                    f"api.http.host: 127.0.0.1\napi.http.port: 9600\nconfig.reload.automatic: false\n")
        traites = f"{LOGS}/bench/traites_{a.config}_{i}.log"
        for f in (traites, f"{LOGS}/bench/rejets.jsonl"):
            if os.path.exists(f):
                os.remove(f)
        env = {"FICHIER_SOURCE": fichier, "IDX_MESURES": "bench-mesures", "IDX_REJETS": "bench-rejets",
               "EXEC_ID": f"{a.config}-{i}", "SINCEDB": "/dev/null", "FICHIERS_TRAITES": traites,
               "FICHIER_REJETS": f"{LOGS}/bench/rejets.jsonl", "SCRIPT_QUALITE": SCRIPT[a.pipeline]}
        cond = conditions()
        time.sleep(a.pause)
        proc = lancer_logstash(SETTINGS_BENCH, env, f"{LOGS}/bench/journal_{a.config}_{i}.log", CONF[a.pipeline])
        t_debut, t_fin, st, statut = attendre_fin("main", fichier, traites, proc, delai=a.delai)
        r = resume_stats(st)
        arreter_logstash(proc)
        if statut != "termine" or not t_debut or not t_fin:
            info(f"   ECHEC de l'exécution ({statut}) : voir le journal. Statistiques : {r}")
            continue
        duree = round(t_fin - t_debut, 2)
        es("POST", "/bench-mesures,bench-rejets/_refresh")
        n_mes, n_rej = compte("bench-mesures"), compte("bench-rejets")
        conforme = (n_mes == att["documents_indexes"] and n_rej == att["rejets_qualite"]
                    and r.get("doublons_409") == att["doublons_refuses"] and r.get("in") == lignes)
        ligne = {"date": maintenant(), "configuration": a.config, "execution": i, "pipeline": a.pipeline,
                 "lot": a.lot, "workers": a.workers, "batch_size": a.batch, "queue": a.queue,
                 "refresh_interval": a.refresh, "replicas": a.replicas, "lignes": lignes,
                 "evenements_lus": r.get("in"), "duree_s": duree,
                 "debit_evt_s": round(r.get("in", 0) / duree, 1) if duree > 0 else None,
                 "indexes": n_mes, "rejets": n_rej, "doublons_409": r.get("doublons_409"),
                 "erreurs_dlq": r.get("dlq"), "conforme": conforme, **cond, **resume_ressources()}
        ecrire_ligne_resultat(ligne)
        resultats.append(ligne)
        info(f"   {r.get('in')} événements en {duree} s -> {ligne['debit_evt_s']} évt/s ; indexés {n_mes}, "
             f"rejets {n_rej}, doublons 409 {r.get('doublons_409')}, DLQ {r.get('dlq')} ; CPU Logstash moy. "
             f"{ligne['cpu_logstash_moy_pct']} %, mémoire JVM max {ligne['heap_logstash_max_mo']} Mo -> "
             f"{'CONFORME' if conforme else 'ECART'}")
    if resultats:
        d = [x["debit_evt_s"] for x in resultats]
        info(f"== '{a.config}' : débit moyen {statistics.mean(d):.1f} évt/s"
             + (f" (écart-type {statistics.stdev(d):.1f})" if len(d) > 1 else "")
             + f" sur {len(d)} exécution(s). Résultats : {MESURES}/resultats.csv")


def cmd_comparer(a):
    chemin = f"{MESURES}/resultats.csv"
    with open(chemin, encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    if a.lot:
        lignes = [l for l in lignes if l["lot"] == a.lot]
    groupes = {}
    for l in lignes:
        groupes.setdefault(l["configuration"], []).append(l)
    ref = None
    base = next((c for c in groupes if c.startswith("initial")), None)
    if base:
        ref = statistics.mean(float(x["debit_evt_s"]) for x in groupes[base])
    out = []
    for cfg, ls in groupes.items():
        deb = [float(x["debit_evt_s"]) for x in ls]
        dur = [float(x["duree_s"]) for x in ls]
        l0 = ls[0]
        out.append([cfg, f"w={l0['workers']} b={l0['batch_size']} q={l0['queue']} r={l0['refresh_interval']} rep={l0['replicas']}",
                    len(ls), f"{statistics.mean(dur):.1f}", f"{statistics.mean(deb):.1f}",
                    f"{statistics.stdev(deb):.1f}" if len(deb) > 1 else "-",
                    f"{(statistics.mean(deb) / ref - 1) * 100:+.0f} %" if ref else "-",
                    "/".join(sorted({x['indexes'] for x in ls})), "/".join(sorted({x['rejets'] for x in ls})),
                    "/".join(sorted({x['doublons_409'] for x in ls})),
                    "oui" if all(x["conforme"] == "True" for x in ls) else "NON"])
    entetes = ["config", "paramètres", "exéc.", "durée moy. (s)", "débit moy. (évt/s)", "écart-type",
               "gain / initial", "indexés", "rejets", "409", "conforme"]
    tableau(out, entetes)
    with open(f"{MESURES}/comparatif.md", "w", encoding="utf-8") as f:
        f.write("| " + " | ".join(entetes) + " |\n|" + "---|" * len(entetes) + "\n")
        for l in out:
            f.write("| " + " | ".join(str(x) for x in l) + " |\n")
    info(f"Tableau enregistré : {MESURES}/comparatif.md")


# --------------------------------------------------------------------------- ingestion v2
def env_v2(a, fichier):
    return {"FICHIER_SOURCE": fichier, "IDX_MESURES": a.idx_mesures, "IDX_REJETS": a.idx_rejets,
            "IDX_ATTENTE": ALIAS["attente"], "EXEC_ID": a.exec_id, "SINCEDB": SINCEDB_V2,
            "FICHIERS_TRAITES": TRAITES_V2, "FICHIER_REJETS": f"{LOGS}/rejets_sante.jsonl",
            "SCRIPT_QUALITE": SCRIPT["v2"], "DLQ_PATH": f"{DATA_V2}/dead_letter_queue"}


def regler_pipelines(workers=None, batch=None):
    """Reporte dans pipelines.yml (pipeline sante-v2) les réglages retenus après les mesures."""
    chemin = f"{SETTINGS_V2}/pipelines.yml"
    with open(chemin, encoding="utf-8") as f:
        txt = f.read()
    if workers:
        txt = re.sub(r"pipeline\.workers: \d+", f"pipeline.workers: {workers}", txt, count=1)
    if batch:
        txt = re.sub(r"pipeline\.batch\.size: \d+", f"pipeline.batch.size: {batch}", txt, count=1)
    with open(chemin, "w", encoding="utf-8") as f:
        f.write(txt)
    os.chmod(chemin, 0o644)
    w = re.search(r"pipeline\.workers: (\d+)", txt).group(1)
    b = re.search(r"pipeline\.batch\.size: (\d+)", txt).group(1)
    info(f"   pipelines.yml (sante-v2) : pipeline.workers={w}, pipeline.batch.size={b}, queue.type=persisted")
    return int(w), int(b)


def ingerer(a):
    """Ingestion avec la configuration finale (pipelines.yml : sante-v2 + sante-dlq).
    a.panne : aucune | kill (arrêt brutal de Logstash) | arret-es (arrêt d'Elasticsearch sur elk-01)."""
    exiger_root()
    if logstash_en_cours():
        raise SystemExit("Un Logstash tourne déjà : l'arrêter avant.")
    fichier = f"{LOTS[a.lot]}/mesures_signes_vitaux.csv"
    lignes = nb_lignes(fichier)
    workers, batch = regler_pipelines(getattr(a, "workers", None), getattr(a, "batch", None))
    preparer_dossier(f"{DATA_V2}/dead_letter_queue")
    preparer_dossier(f"{DATA_V2}/dead_letter_queue/sante-v2")
    deja_lu = (not a.reset_sincedb) and fichier_termine(TRAITES_V2, fichier)
    if a.reset_sincedb:
        for f in (SINCEDB_V2, TRAITES_V2):
            if os.path.exists(f):
                os.remove(f)
        info("   Position de lecture remise à zéro (sincedb supprimé) : le lot sera relu entièrement")
    else:
        info("   Position de lecture conservée (sincedb) : seules les lignes non encore lues seront traitées")
    cible_mes, cible_rej = index_reel(a.idx_mesures), index_reel(a.idx_rejets)
    avant = {"mesures": compte(cible_mes), "rejets": compte(cible_rej), "attente": compte(ALIAS["attente"])}
    reglages_origine = None
    if a.optim_index:
        s = es("GET", f"/{cible_mes}/_settings/index.number_of_replicas,index.refresh_interval?include_defaults=true")
        reglages_origine = (s, cible_mes)
        for idx in (cible_mes, cible_rej):
            reglages_index(idx, refresh="-1", replicas=0)
        info("   Réglages d'ingestion : refresh_interval=-1, number_of_replicas=0 (rétablis à la fin)")
    preuve = {"execution_id": a.exec_id, "lot": a.lot, "fichier": fichier, "lignes_fichier": lignes,
              "panne": a.panne, "reset_sincedb": a.reset_sincedb, "debut": maintenant(),
              "workers": workers, "batch_size": batch, "queue": "persisted", "optim_index": a.optim_index,
              "avant": avant, "conditions": conditions(), "phases": []}
    env = env_v2(a, fichier)
    journal = f"{LOGS}/journal_{a.exec_id}.log"
    etat = {"fait": False}

    def panne(st):
        if etat["fait"]:
            return None
        n_in = st.get("events", {}).get("in", 0)
        if a.panne == "kill" and n_in >= 0.4 * lignes:
            etat["fait"] = True
            info(f"   >>> PANNE : arrêt brutal de Logstash (kill -9) après {n_in} événements lus")
            return "stop"
        if a.panne == "arret-es" and n_in >= 0.3 * lignes:
            etat["fait"] = True
            info(f"   >>> PANNE : arrêt d'Elasticsearch sur elk-01 après {n_in} événements lus")
            subprocess.run(["systemctl", "stop", "elasticsearch"])
            obs = []
            for _ in range(9):                         # 45 s d'observation pendant la panne
                time.sleep(5)
                r = resume_stats(stats_logstash("sante-v2"))
                obs.append({"t": maintenant(), **r})
                info(f"       pendant la panne : lus {r.get('in')}, sortis {r.get('out')}, "
                     f"en file persistante {r.get('queue_evenements')}")
            preuve["observation_panne"] = obs
            info("   >>> REPRISE : redémarrage d'Elasticsearch")
            subprocess.run(["systemctl", "start", "elasticsearch"])
            for _ in range(60):
                if es_disponible() in ("yellow", "green"):
                    break
                time.sleep(3)
            info(f"   Elasticsearch de nouveau disponible ({es_disponible()})")
        return None

    proc = lancer_logstash(SETTINGS_V2, env, journal)
    t_debut, t_fin, st, statut = attendre_fin("sante-v2", fichier, TRAITES_V2, proc, delai=a.delai,
                                              pendant=panne if a.panne != "aucune" else None, deja_lu=deja_lu)
    r1 = resume_stats(st)
    if statut == "interrompu":
        arreter_logstash(proc, brutal=True)
        preuve["phases"].append({"phase": "avant arrêt brutal", **r1})
        info(f"   Logstash tué. Lus : {r1.get('in')}, sortis : {r1.get('out')}, "
             f"en file persistante : {r1.get('queue_evenements')}")
        info(f"   Documents présents juste après l'arrêt : {compte(cible_mes)} mesures")
        time.sleep(5)
        info("   >>> REPRISE : relance de Logstash avec la même configuration (sans rien supprimer)")
        proc = lancer_logstash(SETTINGS_V2, env, journal.replace(".log", "_reprise.log"))
        t_debut2, t_fin, st, statut = attendre_fin("sante-v2", fichier, TRAITES_V2, proc, delai=a.delai)
        r2 = resume_stats(st)
        preuve["phases"].append({"phase": "après reprise", **r2})
    else:
        preuve["phases"].append({"phase": "exécution", **r1})
    if a.lot == "test":                                  # laisser le pipeline DLQ traiter
        for _ in range(40):
            if compte(ALIAS["attente"]) >= avant["attente"] + 3:
                break
            time.sleep(1.5)
    arreter_logstash(proc)
    if reglages_origine:
        for idx in (cible_mes, cible_rej):
            reglages_index(idx, refresh="1s", replicas=1)
        attendre_sante(f"{cible_mes},{cible_rej}", "green", 180)
        info("   Réglages d'origine rétablis : refresh_interval=1s, number_of_replicas=1")
    apres = {"mesures": compte(cible_mes), "rejets": compte(cible_rej), "attente": compte(ALIAS["attente"])}
    preuve.update({"statut": statut, "fin": maintenant(), "apres": apres, "ressources": resume_ressources(),
                   "duree_traitement_s": round(t_fin - t_debut, 2) if t_debut and t_fin and len(preuve["phases"]) == 1 else None,
                   "execution_id_mesures": termes(cible_mes, "execution_id"),
                   "execution_id_rejets": termes(cible_rej, "execution_id"),
                   "doublons_409_total": sum(p.get("doublons_409", 0) for p in preuve["phases"]),
                   "lus_total": sum(p.get("in", 0) for p in preuve["phases"])})
    sauver_preuve(a.exec_id, preuve)
    info(f"== {a.exec_id} : statut {statut}")
    tableau([[k, avant[k], apres[k], apres[k] - avant[k]] for k in ("mesures", "rejets", "attente")],
            ["index", "avant", "après", "écart"])
    info(f"   Lus : {preuve['lus_total']} ; refus 409 (déjà présents) : {preuve['doublons_409_total']} ; "
         f"execution_id dans les mesures : {preuve['execution_id_mesures']}")
    return preuve


def cmd_ingerer(a):
    ingerer(a)


# --------------------------------------------------------------------------- scénarios
def args_ingestion(**kw):
    base = dict(lot="25k", exec_id="manuel", reset_sincedb=False, panne="aucune", optim_index=False,
                idx_mesures=ALIAS["mesures"], idx_rejets=ALIAS["rejets"], delai=1800, workers=None, batch=None)
    base.update(kw)
    return argparse.Namespace(**base)


def reinitialiser_index():
    for cle in ("mesures", "rejets"):
        supprimer_index(INDEX[cle])
        creer_index(INDEX[cle], cle)
        poser_alias(ALIAS[cle], INDEX[cle])
    attendre_sante("sante-mesures-v2,sante-rejets-v2", "green", 120)
    info("   Index sante-mesures-v2 et sante-rejets-v2 recréés vides (alias reposés)")


def verifier(lot, titre):
    att = manifeste(lot)["resultats_attendus_ingestion"]
    n_mes, n_rej = compte(ALIAS["mesures"]), compte(ALIAS["rejets"])
    card = cardinalite(ALIAS["mesures"], "mesure_id")
    ok = n_mes == att["documents_indexes"] and n_rej == att["rejets_qualite"] and card == n_mes
    info(f"== Vérification ({titre}) : mesures {n_mes} (attendu {att['documents_indexes']}), "
         f"rejets {n_rej} (attendu {att['rejets_qualite']}), mesure_id distincts {card} "
         f"-> {'CONFORME, aucun doublon fonctionnel' if ok else 'ECART'}")
    return {"mesures": n_mes, "rejets": n_rej, "mesure_id_distincts": card,
            "attendu_mesures": att["documents_indexes"], "attendu_rejets": att["rejets_qualite"], "conforme": ok}


def cmd_scenario(a):
    exiger_root()
    m = manifeste("25k")
    dsrc = m["volumes"]["doublons_exacts"]
    if a.nom == "reexecution":
        info("##### Test de réexécution du même lot (25k) #####")
        reinitialiser_index()
        p1 = ingerer(args_ingestion(exec_id="reexec-1", reset_sincedb=True))
        v1 = verifier("25k", "après la 1re exécution")
        info("--- 2e exécution du MÊME lot, position de lecture remise à zéro (relance volontaire)")
        p2 = ingerer(args_ingestion(exec_id="reexec-2", reset_sincedb=True))
        v2 = verifier("25k", "après la 2e exécution")
        info("--- 3e lancement SANS remise à zéro : le sincedb indique que le fichier a déjà été lu")
        p3 = ingerer(args_ingestion(exec_id="reexec-3", reset_sincedb=False, delai=90))
        v3 = verifier("25k", "après le 3e lancement")
        bilan = {"doublons_source_manifeste": dsrc,
                 "exec1": {"lus": p1["lus_total"], "refus_409": p1["doublons_409_total"],
                           "interpretation": "index vide : chaque 409 est un doublon PRESENT DANS LA SOURCE"},
                 "exec2": {"lus": p2["lus_total"], "refus_409": p2["doublons_409_total"],
                           "deja_indexes": p2["doublons_409_total"] - dsrc,
                           "interpretation": "409 = mesures déjà indexées par l'exécution 1 + doublons de la source"},
                 "exec3": {"lus": p3["lus_total"], "statut": p3["statut"]},
                 "verifications": [v1, v2, v3],
                 "execution_id_mesures_final": termes(ALIAS["mesures"], "execution_id")}
        sauver_preuve("scenario_reexecution", bilan)
        tableau([["1 (index vide)", p1["lus_total"], p1["doublons_409_total"], dsrc, 0, v1["mesures"]],
                 ["2 (même lot)", p2["lus_total"], p2["doublons_409_total"], dsrc,
                  p2["doublons_409_total"] - dsrc, v2["mesures"]],
                 ["3 (sincedb conservé)", p3["lus_total"], p3["doublons_409_total"], "-", "-", v3["mesures"]]],
                ["exécution", "lus", "refus 409", "dont doublons source", "dont déjà indexés", "documents"])
        info(f"execution_id des mesures : {bilan['execution_id_mesures_final']} "
             "(aucun document réécrit par la 2e exécution)")
    elif a.nom == "interruption":
        info("##### Test d'interruption brutale de Logstash (kill -9) et de reprise #####")
        reinitialiser_index()
        p = ingerer(args_ingestion(exec_id="interruption", reset_sincedb=True, panne="kill"))
        v = verifier("25k", "après reprise automatique")
        rattrapage = None
        if not v["conforme"]:
            info("--- Procédure de récupération : relance du lot complet (identifiants stables -> pas de doublon)")
            pr = ingerer(args_ingestion(exec_id="rattrapage", reset_sincedb=True))
            rattrapage = {"lus": pr["lus_total"], "verification": verifier("25k", "après rattrapage")}
        sauver_preuve("scenario_interruption", {"ingestion": p, "verification": v, "rattrapage": rattrapage,
                                                "doublons_source_manifeste": dsrc})
    elif a.nom == "panne-es":
        info("##### Test de panne d'infrastructure : arrêt d'Elasticsearch pendant l'ingestion #####")
        reinitialiser_index()
        p = ingerer(args_ingestion(exec_id="panne-es", reset_sincedb=True, panne="arret-es"))
        v = verifier("25k", "après retour d'Elasticsearch")
        sauver_preuve("scenario_panne_es", {"ingestion": p, "verification": v})
    elif a.nom == "interruption-initial":
        avant_correction()
    elif a.nom == "dlq":
        info("##### Test des erreurs d'indexation : dead letter queue -> sante-attente #####")
        supprimer_index("test-mesures", "test-rejets")
        creer_index("test-mesures", "mesures")
        creer_index("test-rejets", "rejets")
        attendre_sante("test-mesures,test-rejets", "green", 60)
        p = ingerer(args_ingestion(exec_id="test-dlq", lot="test", reset_sincedb=True,
                                   idx_mesures="test-mesures", idx_rejets="test-rejets", delai=300))
        r = es("POST", f"/{ALIAS['attente']}/_search",
               {"size": 10, "query": {"term": {"execution_id": "test-dlq"}},
                "_source": ["mesure_id", "statut_attente", "plugin_dlq", "raison_dlq"]})
        en_attente = [h["_source"] for h in r["hits"]["hits"]]
        info(f"== test-mesures : {compte('test-mesures')} documents (attendu 2) ; "
             f"en attente : {len(en_attente)} (attendu 3)")
        for d in en_attente:
            info(f"   {d.get('mesure_id')} | {d.get('statut_attente')} | {str(d.get('raison_dlq'))[:150]}...")
        sauver_preuve("scenario_dlq", {"ingestion": p, "test_mesures": compte("test-mesures"),
                                       "en_attente": en_attente})


def avant_correction():
    """AVANT correction : le pipeline INITIAL (TP4) face à une interruption brutale.
    File en mémoire et sincedb /dev/null : les événements en cours sont perdus, aucune reprise
    à l'endroit de l'arrêt, la relance relit tout et chaque doublon écrit un avertissement."""
    info("##### AVANT correction : interruption brutale du pipeline INITIAL (TP4) #####")
    fichier = f"{LOTS['25k']}/mesures_signes_vitaux.csv"
    lignes = nb_lignes(fichier)
    att = manifeste("25k")["resultats_attendus_ingestion"]
    supprimer_index("bench-mesures", "bench-rejets")
    creer_index("bench-mesures", "mesures")
    creer_index("bench-rejets", "rejets")
    attendre_sante("bench-mesures,bench-rejets", "green", 120)
    vider_dossier(DATA_BENCH)
    with open(f"{SETTINGS_BENCH}/logstash.yml", "w") as f:
        f.write(f"path.data: {DATA_BENCH}\npath.logs: {LOGS}/bench\npipeline.workers: 2\n"
                f"pipeline.batch.size: 125\nqueue.type: memory\ndead_letter_queue.enable: false\n"
                f"api.http.host: 127.0.0.1\napi.http.port: 9600\nconfig.reload.automatic: false\n")
    traites = f"{LOGS}/bench/traites_avant.log"
    if os.path.exists(traites):
        os.remove(traites)
    env = {"FICHIER_SOURCE": fichier, "IDX_MESURES": "bench-mesures", "IDX_REJETS": "bench-rejets",
           "FICHIERS_TRAITES": traites, "FICHIER_REJETS": f"{LOGS}/bench/rejets_avant.jsonl",
           "SCRIPT_QUALITE": SCRIPT["initial"]}
    j1, j2 = f"{LOGS}/bench/journal_avant_1.log", f"{LOGS}/bench/journal_avant_2.log"
    proc = lancer_logstash(SETTINGS_BENCH, env, j1, CONF["initial"])
    _, _, st, statut = attendre_fin("main", fichier, traites, proc,
                                    pendant=lambda s: "stop" if s.get("events", {}).get("in", 0) >= 0.4 * lignes else None)
    r1 = resume_stats(st)
    arreter_logstash(proc, brutal=True)
    info(f"   >>> PANNE : Logstash tué (kill -9) après {r1.get('in')} événements lus")
    time.sleep(3)
    n1, j1r = compte("bench-mesures"), compte("bench-rejets")
    en_vol = r1.get("in", 0) - r1.get("out", 0)
    info(f"   Juste après l'arrêt : {n1} mesures + {j1r} rejets écrits ; {en_vol} événement(s) lus mais pas encore "
         "écrits, gardés uniquement en mémoire : PERDUS (file en mémoire)")
    info("   >>> Relance du pipeline initial (sincedb /dev/null : aucune position de lecture conservée)")
    proc = lancer_logstash(SETTINGS_BENCH, env, j2, CONF["initial"])
    _, _, st, statut2 = attendre_fin("main", fichier, traites, proc)
    r2 = resume_stats(st)
    arreter_logstash(proc)
    n2, j2r = compte("bench-mesures"), compte("bench-rejets")
    with open(j2, encoding="utf-8", errors="replace") as f:
        avert = sum(1 for l in f if "version_conflict_engine_exception" in l)
    preuve = {"pipeline": "initial (TP4)", "lignes_fichier": lignes,
              "phase1_kill": {"lus": r1.get("in"), "sortis": r1.get("out"), "mesures_ecrites": n1,
                              "rejets_ecrits": j1r, "en_memoire_perdus": en_vol},
              "phase2_relance": {"statut": statut2, "lus": r2.get("in"), "refus_409": r2.get("doublons_409"),
                                 "avertissements_409_journal": avert, "mesures": n2, "rejets": j2r},
              "attendu": att, "conditions": conditions()}
    sauver_preuve("scenario_interruption_initial", preuve)
    tableau([["arrêt brutal (40 %)", r1.get("in"), n1, j1r, "-", en_vol, "-"],
             ["relance", r2.get("in"), n2, j2r, r2.get("doublons_409"), "-", avert]],
            ["phase", "lus", "mesures", "rejets", "refus 409", "perdus en mémoire", "avertissements 409"])
    info(f"   Constat : la relance a relu les {r2.get('in')} lignes depuis le début (aucune reprise à l'endroit "
         f"de l'arrêt) ; le résultat final n'est complet ({n2} / {att['documents_indexes']}) que parce que tout "
         f"est relu ; le journal reçoit {avert} avertissements de doublons.")


def cmd_reprendre_attente(a):
    """Reprise des événements mis en attente : on ne garde que les champs prévus par le mapping,
    on les recrée dans l'index cible (create : pas d'écrasement), puis on les marque 'repris'."""
    champs = set(mapping_fichier("mesures")["mappings"]["properties"].keys())
    r = es("POST", f"/{ALIAS['attente']}/_search",
           {"size": 1000, "query": {"term": {"statut_attente": "a_traiter"}}})
    n = 0
    for h in r["hits"]["hits"]:
        src = h["_source"]
        doc = {k: v for k, v in src.items() if k in champs}
        rep = es("PUT", f"/{a.cible}/_create/{h['_id']}", doc, tolerer=(409,))
        etat = "deja_present" if rep.get("status") == 409 else "repris"
        es("POST", f"/{ALIAS['attente']}/_update/{h['_id']}",
           {"doc": {"statut_attente": etat, "date_reprise": maintenant()}})
        n += 1
        info(f"   {h['_id']} -> {a.cible} : {etat} (champs retirés : {sorted(set(src) - champs - {'raison_dlq', 'plugin_dlq', 'date_dlq', 'statut_attente', 'tags'})})")
    info(f"{n} événement(s) repris. {a.cible} : {compte(a.cible)} documents")


# --------------------------------------------------------------------------- bilan
def cmd_bilan(a):
    m = manifeste(a.lot)
    att = m["resultats_attendus_ingestion"]
    v = m["volumes"]
    preuve = None
    if a.preuve and os.path.exists(f"{PREUVES}/{a.preuve}.json"):
        with open(f"{PREUVES}/{a.preuve}.json", encoding="utf-8") as f:
            preuve = json.load(f)
    n_mes, n_rej = compte(ALIAS["mesures"]), compte(ALIAS["rejets"])
    n_att = compte(ALIAS["attente"], {"term": {"statut_attente": "a_traiter"}})
    card = cardinalite(ALIAS["mesures"], "mesure_id")
    lus = preuve["lus_total"] if preuve else None
    d409 = preuve["doublons_409_total"] if preuve else None
    lignes = [["Lignes du fichier (en-tête comprise)", m["fichier"]["lignes_totales"], m["fichier"]["lignes_totales"]],
              ["Mesures distinctes générées", v["enregistrements_distincts"], v["enregistrements_distincts"]],
              ["Doublons exacts dans la source", v["doublons_exacts"], v["doublons_exacts"]],
              ["Evénements lus (dernière exécution)", att["evenements_lus_par_logstash"], lus if lus is not None else "-"],
              ["Refus 409 (doublons évités)", att["doublons_refuses"], d409 if d409 is not None else "-"],
              ["Rejets qualité (sante-rejets)", att["rejets_qualite"], n_rej],
              ["Mesures indexées (sante-mesures)", att["documents_indexes"], n_mes],
              ["mesure_id distincts dans sante-mesures", att["documents_indexes"], card],
              ["En attente non traités (sante-attente)", 0, n_att]]
    out = [[l[0], l[1], l[2], "OK" if str(l[1]) == str(l[2]) or l[2] == "-" else "ECART"] for l in lignes]
    info(f"=== BILAN CHIFFRÉ - lot {a.lot} ===")
    tableau(out, ["Indicateur", "Attendu", "Obtenu", "Etat"])
    info(f"\nContrôle : {n_mes} indexées + {n_rej} rejetées + {v['doublons_exacts']} doublons source + 1 en-tête "
         f"= {n_mes + n_rej + v['doublons_exacts'] + 1} (lignes du fichier : {m['fichier']['lignes_totales']})")
    cats = termes(ALIAS["rejets"], "categorie_anomalie")
    info("\nRejets par catégorie : " + ", ".join(f"{k} {c}" for k, c in cats.items()))
    info("Attendu par catégorie : " + ", ".join(f"{k} {d['total']}" for k, d in m["anomalies_par_categorie"].items()
                                               if k != "format_non_normalise"))
    n_corr = compte(ALIAS["mesures"], {"exists": {"field": "corrections"}})
    info(f"Mesures corrigées : {n_corr} (attendu {att['corrections_appliquees']})")
    info(f"execution_id (mesures) : {termes(ALIAS['mesures'], 'execution_id')}")
    prevu = mapping_fichier("mesures")["mappings"]["properties"]
    reel = es("GET", f"/{index_reel(ALIAS['mesures'])}/_mapping")
    reel = list(reel.values())[0]["mappings"]
    ecarts = [c for c, d in prevu.items()
              if reel["properties"].get(c, {}).get("type", "object") != d.get("type", "object")]
    info(f"Mapping : dynamic={reel.get('dynamic')}, {len(prevu)} champs prévus, {len(reel['properties'])} réels, "
         f"écarts de type : {ecarts or 'aucun'}")
    sauver_preuve("bilan_" + a.lot, {"tableau": out, "rejets_par_categorie": cats, "corrections": n_corr,
                                    "mapping_ecarts": ecarts})


# --------------------------------------------------------------------------- export Spark
def cmd_exporter(a):
    os.makedirs(EXPORT, exist_ok=True)
    sortie = f"{EXPORT}/sante_mesures.jsonl"
    n = 0
    r = es("POST", f"/{ALIAS['mesures']}/_search?scroll=2m", {"size": 5000, "sort": ["_doc"]})
    with open(sortie, "w", encoding="utf-8") as f:
        while r["hits"]["hits"]:
            for h in r["hits"]["hits"]:
                f.write(json.dumps(h["_source"], ensure_ascii=False) + "\n")
                n += 1
            r = es("POST", "/_search/scroll", {"scroll": "2m", "scroll_id": r["_scroll_id"]})
    es("DELETE", "/_search/scroll", {"scroll_id": r["_scroll_id"]}, tolerer=(404,))
    os.chmod(sortie, 0o644)
    info(f"{n} documents exportés vers {sortie} (attendu : {compte(ALIAS['mesures'])})")
    info("Copie vers SPARK-01 : scp " + sortie + " student@spark-01:~/tp5/")


# =========================================================================== main
def main():
    ap = argparse.ArgumentParser(description="TP5 - chaîne d'ingestion fiabilisée")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("installer"); p.add_argument("--regenerer", action="store_true")
    p.set_defaults(f=cmd_installer)
    p = sp.add_parser("index"); p.add_argument("--reset", action="store_true")
    p.add_argument("--reset-attente", action="store_true"); p.set_defaults(f=cmd_index)
    p = sp.add_parser("mesurer")
    p.add_argument("--config", required=True); p.add_argument("--pipeline", choices=["initial", "v2"], default="initial")
    p.add_argument("--workers", type=int, default=2); p.add_argument("--batch", type=int, default=125)
    p.add_argument("--queue", choices=["memory", "persisted"], default="memory")
    p.add_argument("--refresh", default="1s"); p.add_argument("--replicas", type=int, default=1)
    p.add_argument("--lot", choices=["25k", "50k"], default="25k"); p.add_argument("--runs", type=int, default=3)
    p.add_argument("--pause", type=int, default=10); p.add_argument("--delai", type=int, default=1800)
    p.set_defaults(f=cmd_mesurer)
    p = sp.add_parser("comparer"); p.add_argument("--lot"); p.set_defaults(f=cmd_comparer)
    p = sp.add_parser("ingerer")
    p.add_argument("--exec-id", required=True); p.add_argument("--lot", choices=["25k", "50k", "test"], default="25k")
    p.add_argument("--reset-sincedb", action="store_true")
    p.add_argument("--panne", choices=["aucune", "kill", "arret-es"], default="aucune")
    p.add_argument("--optim-index", action="store_true")
    p.add_argument("--idx-mesures", default=ALIAS["mesures"]); p.add_argument("--idx-rejets", default=ALIAS["rejets"])
    p.add_argument("--workers", type=int); p.add_argument("--batch", type=int)
    p.add_argument("--delai", type=int, default=1800); p.set_defaults(f=cmd_ingerer)
    p = sp.add_parser("scenario"); p.add_argument("nom", choices=["interruption-initial", "reexecution", "interruption", "panne-es", "dlq"])
    p.set_defaults(f=cmd_scenario)
    p = sp.add_parser("reprendre-attente"); p.add_argument("--cible", default="test-mesures")
    p.set_defaults(f=cmd_reprendre_attente)
    p = sp.add_parser("bilan"); p.add_argument("--lot", default="25k"); p.add_argument("--preuve", default="final")
    p.set_defaults(f=cmd_bilan)
    p = sp.add_parser("exporter"); p.set_defaults(f=cmd_exporter)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, lambda *x: sys.exit("\nInterrompu par l'utilisateur."))
    main()
