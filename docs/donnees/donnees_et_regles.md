# TP6 – Données, formats et règles du flux

SOMDA Mwingoum Yanis Fadel / KOUMA Lassana

## 1. Les trois jeux de données

| Jeu | Fichier(s) | Volume | Origine |
|---|---|---|---|
| Historique (batch) | `historique/mesures_50k.jsonl`, `rejets_50k.jsonl` | 47 600 mesures valides et 2 400 rejets | Lot de 50 000 mesures du TP5, passé dans le pipeline Logstash fiabilisé, indexé dans `sante-mesures-50k` / `sante-rejets-50k`, puis exporté d'Elasticsearch |
| Relations (graphe) | `graphe/sommets.csv`, `graphe/aretes.csv` | environ 3 589 sommets, 24 300 arêtes | Construit par `construire_graphe.py` à partir de l'historique |
| Flux (streaming) | `flux/entree/flux_NNNNN.json` | 10 000 événements distincts (environ 10 300 lignes avec les doublons) | Produit progressivement par `generateur_flux.py` |

## 2. Historique : une mesure (24 champs)

| Champ | Type | Exemple / règle |
|---|---|---|
| mesure_id | texte | `MES-000002` (identifiant de la source) |
| patient_id | texte | `PAT-00001` |
| sexe, age | texte, entier | `M`, 82 |
| service | texte | une des 6 valeurs du référentiel |
| chambre | texte | `CAR-310` (code service, étage, lit) |
| dispositif_id | texte | `MON-CAR-10` (moniteur du lit 10) |
| horodatage | date ISO 8601 UTC | `2026-10-01T00:24:36.000Z` |
| frequence_cardiaque, spo2, tension_systolique, tension_diastolique, frequence_respiratoire | entiers | plages de vraisemblance ci-dessous |
| pression_arterielle_moyenne, temperature | décimaux | calculée par Logstash ; °C |
| sous_oxygene | booléen | |
| commentaire_soignant | texte, facultatif | |
| statut, niveau_gravite | texte | `normal` / `alerte` ; `aucun`, `modere`, `eleve`, `critique` |
| alertes, nb_alertes | liste, entier | `hypoxie`, `fievre`, `tachycardie`… (règles du TP4) |
| corrections | liste | corrections appliquées par Logstash |
| empreinte, execution_id | texte | traçabilité TP5 (empreinte SHA-256 = identifiant du document) |

Les rejets gardent les valeurs brutes en texte, avec `categorie_anomalie`, `motifs_rejet`, `champs_en_erreur` et `ligne_brute`.

## 3. Convention d'identifiants (commune aux trois composantes)

| Entité | Identifiant métier | Identifiant de sommet GraphX (Long) |
|---|---|---|
| Patient | `PAT-nnnnn` | 1 000 000 + n |
| Moniteur | `MON-<SVC>-ll` | 2 000 000 + 100 × rang du service + ll |
| Chambre | `<SVC>-<n°>` | 3 000 000 + 1 000 × rang du service + n° |
| Service | nom du référentiel | 4 000 000 + rang |
| Mesure (historique) | `MES-nnnnnn` | – |
| Événement (flux) | `EVT-nnnnnnn` | – |

Rang des services : CAR 1, REA 2, URG 3, PNE 4, GER 5, MED 6. L'identifiant de sommet se recalcule à partir de l'identifiant métier (et inversement) : il est stable d'une exécution à l'autre, et un patient du flux se retrouve directement dans le graphe et dans l'historique.

## 4. Graphe

Sommets : `id, type, cle, service, age, sexe, nb_mesures, pct_alerte, nb_fievre, nb_patients, debut, fin`.
Arêtes : `src, dst, type, poids, debut, fin`.

| Relation | Sens | Poids | Sens métier |
|---|---|---|---|
| SURVEILLE_PAR | patient → moniteur | nombre de mesures | traçabilité des équipements |
| SEJOURNE_DANS | patient → chambre | durée observée (h) | localisation |
| APPARTIENT_A | chambre → service | 1 | organisation |
| AFFECTE_A | moniteur → service | 1 | organisation |
| CONTACT | patient → patient (src < dst) | recouvrement (h) | cohabitation d'au moins 6 h dans la même chambre : exposition en cas d'infection |

## 5. Le flux d'événements

Une ligne JSON par événement, un fichier toutes les 2 s (80 événements, 2 minutes de temps événementiel), déposé de façon atomique (écriture dans `tmp/` puis renommage).

```json
{"event_id": "EVT-0000853", "type": "mesure_vitale", "event_time": "2026-10-08T00:20:58Z", "patient_id": "PAT-03644",
 "dispositif_id": "MON-GER-05", "service": "Gériatrie", "emis_le": "2026-10-28T03:03:15Z",
 "fc": 74, "spo2": 98, "tas": 135, "tad": 76, "temperature": 36.8, "fr": 14}
{"event_id": "EVT-0000871", "type": "alarme_technique", ..., "alarme": "artefact_signal"}
{"event_id": "EVT-0000866", "type": "evenement_patient", ..., "action": "admission"}
```

| Champ | Obligatoire | Règle |
|---|---|---|
| event_id | oui | `EVT-` + 7 chiffres, unique par événement (un doublon garde le même) |
| type | oui | `mesure_vitale` (85 %), `alarme_technique` (8 %), `evenement_patient` (7 %), `controle` (1, à la fin) |
| event_time | oui | ISO 8601 UTC ; c'est le temps utilisé pour les fenêtres |
| patient_id, dispositif_id, service | oui | patients encore hospitalisés le 7 octobre au soir, avec leur moniteur et leur service |
| fc, spo2, tas, tad, temperature | oui pour une mesure | rejeu bruité d'une mesure historique du patient tirée au hasard (bruit gaussien : fc ±2, spo2 ±0,7, tas ±3, tad ±2, température ±0,1) |
| fr | non | absente quand elle l'était dans la mesure historique rejouée (≈ 8 %) |
| alarme / action | selon le type | `capteur_deconnecte`, `batterie_faible`, `artefact_signal` / `admission`, `transfert`, `sortie`, `mobilisation` |
| emis_le | non | heure réelle d'émission |

Plages de vraisemblance (identiques à Logstash) : fc 20–250, spo2 50–100, tas 50–260, tad 20–160, température 30–44 °C, fr 4–60.

### Défauts injectés (vérité terrain dans `flux/journal/verite_terrain.jsonl`)

| Défaut | Part | Traitement attendu par Spark |
|---|---|---|
| json_illisible (ligne tronquée) | ≈ 0,9 % | rejet en quarantaine |
| champ_manquant | ≈ 0,8 % | rejet |
| type_inconnu | ≈ 0,8 % | rejet |
| horodatage_invalide | ≈ 0,8 % | rejet |
| service_inconnu | ≈ 0,9 % | rejet |
| valeur_invalide (hors plage ou non numérique) | ≈ 0,7 % | rejet |
| doublon (même event_id réémis 1 à 5 fichiers plus tard) | ≈ 3 % | écarté, compté une seule fois |
| retard de 5 à 20 min | ≈ 4 % | accepté et compté dans sa fenêtre |
| retard de 60 à 120 min | ≈ 0,4 % | écarté par le filigrane de 30 min |

Un même événement ne porte qu'un défaut. L'ordre de contrôle est celui du tableau : une ligne illisible n'est pas analysée plus loin.

### Stratégie de traitement

1. **Validation** : chaque ligne reçoit un motif de rejet (ou aucun). Les lignes rejetées sont écrites telles quelles, avec leur motif, dans `sorties/invalides/lot_NNNNNN.jsonl` (quarantaine) : rien n'est perdu, rien n'est compté à tort.
2. **Temps événementiel et filigrane de 30 min** : un événement en retard de moins de 30 min est intégré à sa fenêtre ; au-delà, il est écarté et compté par Spark (`numRowsDroppedByWatermark`). 30 min couvre les retards normaux d'un réseau hospitalier (moniteur déconnecté, reprise de batterie) sans garder un état trop gros.
3. **Doublons** : `dropDuplicatesWithinWatermark(event_id)` ; l'identifiant reste en mémoire tant que l'événement est dans le filigrane.
4. **Fenêtres fixes de 15 min**, écrites en mode `append` : une fenêtre n'est écrite qu'une fois, quand elle est définitivement close (filigrane dépassé).
5. **Checkpoint** par requête : en cas d'arrêt, la relance reprend au premier fichier non validé ; les sorties Parquet (journal `_spark_metadata`) et les fichiers par numéro de lot rendent la reprise exacte (ni perte ni double comptage).
