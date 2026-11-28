# Jeu de données du test de charge : composition et règles de génération

TP5 (Jalon 3) : SOMDA Mwingoum Yanis Fadel, KOUMA Lassana

## 1. Principe : on étend le jeu du TP4, on ne le remplace pas

Le jeu du TP4 (Jalon 2) est **repris octet par octet** : ce sont les 6 121 premières lignes du fichier, avec la même empreinte SHA-256 `4354a3f8…`. On y ajoute des mesures synthétiques produites par **le même générateur et les mêmes règles** : mêmes référentiels de services, mêmes profils cliniques, même période (du 1er au 7 octobre 2026), mêmes taux d'anomalies (6 %) et de doublons (2 %).

| | Lot du TP4 (repris) | Extension TP5 | **Total 25k** | Total 50k (montée en charge) |
|---|---|---|---|---|
| Identifiants | MES-000001 à MES-006000 | MES-006001 à MES-025000 | | MES-000001 à MES-050000 |
| Mesures distinctes | 6 000 | 19 000 | **25 000** | 50 000 |
| Patients | 398 (PAT-00001…) | nouveaux patients (à partir de PAT-01001) | 1 626 | 3 344 |
| Anomalies volontaires (6 %) | 360 | 1 140 | **1 500** | 3 000 |
| dont rejets (4 catégories) | 288 | 912 | **1 200** (300 par catégorie) | 2 400 |
| dont corrections (format) | 72 | 228 | **300** | 600 |
| Doublons exacts (2 %) | 120 | 380 | **500** | 1 000 |
| Lignes du fichier (avec l'en-tête) | 6 121 | | **25 501** | 51 001 |
| Mesures indexables attendues | 5 712 | 18 088 | **23 800** | 47 600 |
| SHA-256 du fichier | `4354a3f8…` | | `e3bb6c73…` | `5aa45f63…` |

## 2. Différences entre le jeu du TP4 et celui du test de charge

- **Volume** : passage de 6 000 à 25 000 mesures distinctes (et 50 000 pour la montée en charge). Les 6 000 mesures d'origine sont conservées sans aucune modification.
- **Patients** : les mesures ajoutées concernent de nouveaux patients, hospitalisés la même semaine. Leurs identifiants ne recoupent jamais ceux du TP4, ce qui évite qu'un même patient ait deux âges ou deux sexes différents.
- **Identifiants** : `mesure_id` poursuit la numérotation du TP4. Un même événement garde donc le même identifiant dans tous les jeux (les mesures MES-000001 à MES-006000 sont identiques dans le TP4, dans le lot 25k et dans le lot 50k).
- **Ordre du fichier** : les lignes du TP4 viennent en premier, puis l'extension, triée dans le temps.
- **Règles inchangées** : 16 champs, 6 services, 10 moniteurs par service, moniteur défaillant simulé MON-PNE-07, 5 catégories d'anomalies réparties à parts égales et 8 % de fréquences respiratoires absentes (champ facultatif).

## 3. Reproductibilité et vérification

```
python3 generation/generer_donnees.py --base donnees/tp4_initial --nb 25000 --sortie donnees
```

- La graine de l'extension est fixe : 2026 × 1000 + nombre total de mesures. La même commande produit donc toujours le même fichier, avec la même empreinte SHA-256.
- Le générateur vérifie que le lot du TP4 correspond à son manifeste (SHA-256) avant de l'étendre.
- Le fichier `manifeste_generation.json` décrit la composition du jeu, les volumes, la liste exacte des anomalies (identifiant, catégorie, variante, traitement attendu), la liste des doublons et les résultats attendus de l'ingestion et des règles cliniques.
- Le simulateur `tests/simuler_pipeline_v2.rb` applique le contrôle qualité v2 au fichier et retrouve exactement les valeurs attendues : 23 800 indexées, 1 200 rejets, 500 doublons, 300 corrections, 2 045 mesures en alerte.
