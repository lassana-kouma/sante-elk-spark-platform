# Stratégie d'identifiants, de prévention des doublons et de reprise

TP5 (Jalon 3) : SOMDA Mwingoum Yanis Fadel, KOUMA Lassana

## 1. Identifiant stable

| Élément | Choix | Justification |
|---|---|---|
| Identifiant d'une mesure | `mesure_id` (ex. `MES-000123`), attribué par la source (le moniteur ou le générateur) | Il existe dans la donnée, il est unique par mesure et il est **identique d'une exécution à l'autre**. Un identifiant automatique d'Elasticsearch changerait à chaque envoi, ce qui rendrait les doublons invisibles. |
| `_id` du document | `_id = mesure_id`, via `[@metadata][doc_id]` | Une même mesure ne peut occuper qu'**un seul** document dans l'index. |
| Action d'écriture | `action => "create"` | Si l'identifiant existe déjà, Elasticsearch répond **409** (`version_conflict_engine_exception`) et **ne réécrit pas** le document. Le premier enregistrement est conservé tel quel. |
| Rejet sans identifiant | `_id = SHA-1(ligne brute)` | Une ligne rejetée qui n'a pas de `mesure_id` garde quand même un identifiant stable. |
| Empreinte du contenu | `empreinte = SHA-256(ligne CSV brute)` | Elle prouve que deux lignes sont **strictement identiques**. Deux lignes avec le même `mesure_id` mais des empreintes différentes signaleraient une **correction à la source**, et non un doublon. |
| Trace de l'exécution | `execution_id` (variable `EXEC_ID`) | Indique **quelle exécution** a créé chaque document. |

## 2. Distinguer les deux sortes de doublons

| Origine | Exemple | Comment on la reconnaît |
|---|---|---|
| **Doublon de la source** | La même ligne figure deux fois dans le fichier (500 cas sur 25 000) | Sur un **index vide**, chaque refus 409 correspond à un doublon de la source. Le nombre de 409 est égal à `doublons_exacts` dans le manifeste (500). |
| **Doublon de réexécution** | Le même fichier est relancé après une coupure ou par erreur | À la 2ᵉ exécution : 409 = documents **déjà indexés** (23 800) + doublons de la source (500) = **24 300**. Après le lancement, `execution_id` vaut toujours `reexec-1` pour les 23 800 mesures : aucune n'a été réécrite. |

Les compteurs viennent de l'API de Logstash : `documents.successes` (créés) et `documents.non_retryable_failures` (409) de la sortie `es_mesures`. La commande `tp5.py scenario reexecution` les relève et les enregistre dans `preuves/scenario_reexecution.json`.

Les rejets de qualité utilisent `action => "index"`. Une réexécution les **remplace** (même `_id`), sans en créer de nouveaux. Leur `execution_id` montre donc la dernière exécution, et leur nombre reste égal à 1 200.

## 3. Reprise après interruption

| Mécanisme | Réglage | Effet |
|---|---|---|
| Position de lecture conservée | `sincedb_path => /var/lib/logstash-v2/sincedb_sante` et `sincedb_write_interval => 1` | Au redémarrage, la lecture reprend là où elle s'était arrêtée. Le pipeline initial utilisait `/dev/null` et relisait donc tout depuis le début. |
| File d'attente persistante | `queue.type: persisted` et `queue.max_bytes: 1gb` | Un événement **accepté** par Logstash est écrit sur disque avant d'être traité. Après un `kill -9` ou une coupure, il est rejoué. Avec la file en mémoire, il était perdu. |
| Idempotence | `_id` stable et `create` | Les événements relus deux fois (ceux lus mais pas encore inscrits dans le sincedb) aboutissent à un 409, sans créer de doublon. |
| Procédure de récupération | Relancer le lot en remettant la position de lecture à zéro | Si un doute subsiste, on relit tout le fichier. Grâce aux identifiants, le résultat est le même : 23 800 mesures, et aucun doublon. |
| Fichier déjà traité | `file_completed_log_path` et sincedb | Relancer sans remettre à zéro ne relit rien. C'est le 3ᵉ lancement du scénario de réexécution. |

## 4. Erreurs : qualité, indexation et infrastructure

| Type | Exemples | Traitement | Où les retrouver |
|---|---|---|---|
| **Qualité de la donnée** | date invalide, service inconnu, valeur impossible, champ manquant | Rejet **expliqué** (catégorie, motifs, champs en cause, ligne brute) | Index `sante-rejets` et fichier `rejets_sante.jsonl` |
| **Indexation** (le document est refusé par Elasticsearch, codes 400 et 404) | champ hors mapping `strict`, type incompatible, index absent | **Dead letter queue**, puis le pipeline `sante-dlq`, puis l'index `sante-attente` avec la raison et le statut `a_traiter`. Reprise avec `tp5.py reprendre-attente`. | Index `sante-attente` et fichier `attente_sante.jsonl` |
| **Infrastructure** (temporaire) | Elasticsearch arrêté ou injoignable, 429, 5xx | Réessais **sans limite** (de 2 s à 64 s). Les événements patientent dans la file persistante. | Journal Logstash, et le compteur `queue.events_count` |
| **Doublon** | 409 | Compté par Logstash. Le document existant est conservé. Le journal n'est plus saturé (`silence_errors_in_log`). | Statistiques du pipeline (`non_retryable_failures`) |

**Aucune perte silencieuse.** Pour chaque ligne lue, on vérifie que :
lignes du fichier = mesures indexées + rejets de qualité + doublons refusés + en-tête (+ événements en attente).
Pour le lot de 25 000 mesures : 25 501 = 23 800 + 1 200 + 500 + 1 (+ 0).
