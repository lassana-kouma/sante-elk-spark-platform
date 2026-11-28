# Plateforme Big Data de surveillance des signes vitaux

Chaîne complète **ELK + Spark** pour collecter, fiabiliser et analyser les mesures vitales de six services hospitaliers (données synthétiques).

> Projet final du module *Big Data Avancé*, ENSIASD (Taroudant), 2026-2027.
> **Auteurs :** SOMDA Mwingoum Yanis Fadel · KOUMA Lassana · **Encadrante :** Prof. Loubna KARBIL
> Rapport complet : [`docs/Rapport_Final.pdf`](docs/Rapport_Final.pdf)

---

## Fonctionnalités

| Composant | Rôle |
|---|---|
| **Logstash** | Ingestion des mesures : contrôle qualité, corrections, gestion des doublons, file persistante, dead letter queue |
| **Elasticsearch** | Stockage et recherche sur un cluster de 2 nœuds, avec mappings explicites |
| **Kibana** | 2 tableaux de bord, KPI et requêtes Dev Tools |
| **Spark Batch** | 3 analyses de l'historique, dont la détection d'un moniteur défaillant |
| **Spark Structured Streaming** | Flux de 10 000 événements, reprise exacte sur checkpoint |
| **GraphX** | Graphe de contacts entre patients : composantes, PageRank, triangles, plus courts chemins |

Les résultats de Spark sont réindexés dans Elasticsearch puis affichés dans Kibana.

**Deux scénarios métier** traversent toute la chaîne :
1. **Moniteur défaillant.** `MON-PNE-07` sous-estime la saturation en oxygène et fait passer le taux d'alerte de la Pneumologie de 6,9 % à 14,4 %. Les quatre briques le détectent.
2. **Traçage de contacts.** À partir d'un patient fébrile, le dépistage passe de 241 patients à une liste priorisée de 16.

## Résultats de référence

| Élément | Valeur |
|---|---|
| Lignes lues / indexées / rejetées / doublons | 51 001 / 47 600 / 2 400 / 1 000 |
| Patients ; mesures en alerte | 3 344 ; 4 252 (8,9 %) |
| Spark Batch | 36,6 s ; moniteur suspect `MON-PNE-07` (z = −39,75) |
| Streaming | 10 296 lignes lues ; 489 invalides, 296 doublons, 48 retards > 30 min écartés ; 1 139 fenêtres |
| Graphe | 3 589 sommets, 24 357 arêtes, 210 groupes de contact |
| Validation globale | **20/20** contrôles conformes ([détail](infra/validation/verification_finale.json)) |

## Architecture

| Machine | Adresse | Ressources | Rôle |
|---|---|---|---|
| `elk-01` | 192.168.11.211 | 2 vCPU, 5,8 Go | Elasticsearch (maître), Kibana (port 5601), Logstash |
| `elk-02` | 192.168.11.212 | 2 vCPU, 2,4 Go | Elasticsearch (répliques) |
| `spark-01` | 192.168.11.213 | 2 vCPU, 1,9 Go | Spark 4.2.0 (Scala 2.13, Java 17), mode `local[2]` |

- Ubuntu 22.04 et Python 3.10 sur les trois machines.
- Elasticsearch, Logstash et Kibana 8.19.22, cluster `sante-cluster`. La sécurité est désactivée (réseau privé de TP).
- Les scripts Python n'utilisent que la bibliothèque standard : aucun `pip install`.
- `final.py etat` interroge `spark-01` en SSH : prévoir une clé SSH de `elk-01` vers `spark-01`.

## Structure du dépôt

```
.
├── docs/
│   ├── Rapport_Final.pdf        Rapport technique
│   ├── guide_execution.txt      Commandes de A à Z, dans l'ordre
│   └── donnees/                 Règles des données, génération, identifiants et doublons
├── src/
│   ├── Data_Generation/         Générateurs reproductibles (lot CSV, flux progressif)
│   ├── Logstash/                Pipeline final (v2_fiabilise), pipeline initial (v1), outils tp5.py et tp6_elk.py
│   ├── Elasticsearch/           Mappings, requêtes Dev Tools, objets Kibana
│   ├── Spark_Batch/             Analyses A1, A2, A3
│   ├── Spark_Streaming/         Application de streaming et vérification
│   ├── GraphX/                  Construction du graphe et analyses (Scala)
│   ├── Integration/             final.py (état, réindexation, Kibana, scénarios, validation)
│   └── Tests/                   Simulateurs du contrôle qualité, lot de test DLQ
├── data/
│   ├── historical/              Lot brut (51 001 lignes) et résultats après ingestion (.jsonl.gz)
│   ├── streaming/               125 fichiers du flux, vérité terrain, bilan de génération
│   └── graph/                   Sommets, arêtes, résultats par patient
└── infra/                       Configurations réelles des 3 VM, fiches système, rapport de validation
```

## Reproduire la chaîne

Le code est copié dans `~/final/code` sur les VM (voir l'étape 0 de [`docs/guide_execution.txt`](docs/guide_execution.txt)). Les commandes ci-dessous en sont un résumé.

**1. Données et ingestion (`elk-01`)**
```bash
python3 Data_Generation/generer_donnees.py --base donnees/tp4_initial --nb 50000 --graine 2026 \
        --taux-anomalies 0.06 --taux-doublons 0.02
sudo python3 ~/tp6/outils/tp6_elk.py preparer     # 47 600 mesures, 2 400 rejets
sudo python3 ~/tp6/outils/tp6_elk.py exporter     # export JSON Lines pour Spark
```

**2. Traitements Spark (`spark-01`)**
```bash
OPTS='--master local[2] --driver-memory 1g --py-files ~/tp6/spark/commun.py'
spark-submit $OPTS ~/tp6/batch/analyses_batch.py
spark-submit $OPTS ~/tp6/graphe/construire_graphe.py
spark-shell --master "local[2]" --driver-memory 1g -i ~/tp6/graphe/analyses_graphx.scala

# Streaming : deux terminaux
spark-submit $OPTS ~/tp6/streaming/app_streaming.py --arret-auto      # terminal A
python3 ~/tp6/streaming/generateur_flux.py --evenements 10000         # terminal B
```

**3. Intégration et validation (`elk-01`)**
```bash
python3 ~/final/code/Integration/final.py etat        # disponibilité des composants
python3 ~/final/code/Integration/final.py resultats   # réindexation des résultats Spark
python3 ~/final/code/Integration/final.py kibana      # 2 tableaux de bord, 19 visualisations
python3 ~/final/code/Integration/final.py scenarios   # les 2 scénarios métier
python3 ~/final/code/Integration/final.py verifier    # validation globale : 20/20
```

Les tableaux de bord sont ensuite disponibles sur `http://192.168.11.211:5601` :
**Projet final - Surveillance des signes vitaux** et **Projet final - Résultats Spark (batch, streaming, GraphX)**.

## Données

Toutes les données sont **synthétiques** : aucune ne concerne une personne réelle. Elles sont produites par des générateurs à graine fixe, donc reproductibles (même graine, même empreinte SHA-256). Le manifeste de chaque lot décrit à l'avance le résultat attendu de chaque traitement.

Les fichiers `data/historical/apres_ingestion/*.jsonl.gz` sont compressés pour alléger le dépôt : `gunzip` les restitue au format attendu par Spark.

## Auteurs

- **SOMDA Mwingoum Yanis Fadel**
- **KOUMA Lassana** · [GitHub](https://github.com/lassana-kouma)
