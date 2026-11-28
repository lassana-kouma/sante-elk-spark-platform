# -*- coding: utf-8 -*-
"""
Projet final ELK + Spark - Génération des objets Kibana (SOMDA / KOUMA)

Produit tableaux_de_bord.ndjson : vues de données, visualisations Lens et deux tableaux de bord,
importés ensuite par « final.py kibana » (API Kibana /api/saved_objects/_import).
Le format reprend celui des objets exportés de notre Kibana 8.19 au TP5.

  python3 generer_kibana.py [fichier_sortie]

Tableau de bord 1 - Surveillance des signes vitaux (index sante-mesures-50k et sante-rejets-50k)
  KPI : mesures valides, patients suivis, taux de mesures en alerte, mesures critiques, rejets qualité
  V1 taux d'alerte par service       V2 alertes dans le temps par type   V3 SpO2 moyenne par moniteur
  V4 répartition par gravité         V5 types d'alerte par service       V6 rejets par catégorie
  Contrôles interactifs : service, niveau de gravité, moniteur
Tableau de bord 2 - Résultats Spark (index alimentés par final.py resultats)
  KPI : moniteurs suspects, fenêtres du flux, patients à dépister
  Tableau des moniteurs (score z), taux d'alerte du flux par service (fenêtres de 15 min),
  alarmes techniques par moniteur dans le flux, patients à dépister (GraphX), PageRank
"""
import json
import sys
import uuid

NS = uuid.UUID("6f1d2c1e-6a51-4c9b-9a5e-2b7d1e0f0a00")


def uid(nom):
    """Identifiant stable : un nouvel import remplace les objets au lieu de les dupliquer."""
    return str(uuid.uuid5(NS, nom))


# ------------------------------------------------------------------ vues de données
VUES = {
    "mesures": {"id": "fin-dv-mesures", "titre": "sante-mesures-50k", "nom": "Mesures (sante-mesures-50k)",
                "temps": "horodatage",
                "runtime": {"en_alerte_pct": {"type": "long", "script": {
                    "source": "emit(doc['nb_alertes'].size() > 0 && doc['nb_alertes'].value > 0 ? 100 : 0)"}}}},
    "rejets": {"id": "fin-dv-rejets", "titre": "sante-rejets-50k", "nom": "Rejets qualité (sante-rejets-50k)",
               "temps": None, "runtime": {}},
    "moniteurs": {"id": "fin-dv-moniteurs", "titre": "sante-spark-moniteurs", "nom": "Spark batch - moniteurs",
                  "temps": None, "runtime": {}},
    "fenetres": {"id": "fin-dv-fenetres", "titre": "sante-flux-fenetres", "nom": "Spark streaming - fenêtres",
                 "temps": "debut", "runtime": {}},
    "patients": {"id": "fin-dv-patients", "titre": "sante-graphe-patients", "nom": "GraphX - patients",
                 "temps": None, "runtime": {}},
}


def vue(v):
    a = {"allowHidden": False, "fieldAttrs": "{}", "fieldFormatMap": "{}", "fields": "[]", "name": v["nom"],
         "runtimeFieldMap": json.dumps(v["runtime"]), "sourceFilters": "[]", "title": v["titre"]}
    if v["temps"]:
        a["timeFieldName"] = v["temps"]
    return {"attributes": a, "coreMigrationVersion": "8.8.0", "id": v["id"], "managed": False,
            "references": [], "type": "index-pattern", "typeMigrationVersion": "8.0.0"}


# ------------------------------------------------------------------ colonnes Lens
def c_terms(champ, taille, ordre, libelle, sens="desc", autres=False):
    return {"dataType": "string", "isBucketed": True, "label": libelle, "operationType": "terms",
            "params": {"exclude": [], "excludeIsRegex": False, "include": [], "includeIsRegex": False,
                       "missingBucket": False, "orderBy": {"columnId": ordre, "type": "column"},
                       "orderDirection": sens, "otherBucket": autres, "parentFormat": {"id": "terms"},
                       "size": taille},
            "sourceField": champ, "customLabel": True}


def c_count(libelle, kql=None):
    c = {"dataType": "number", "isBucketed": False, "label": libelle, "operationType": "count",
         "params": {"emptyAsNull": True}, "sourceField": "___records___", "customLabel": True}
    if kql:
        c["filter"] = {"language": "kuery", "query": kql}
    return c


def c_metrique(op, champ, libelle, decimales=1, kql=None):
    c = {"dataType": "number", "isBucketed": False, "label": libelle, "operationType": op,
         "params": {"emptyAsNull": True, "format": {"id": "number", "params": {"decimals": decimales}}},
         "sourceField": champ, "customLabel": True}
    if kql:
        c["filter"] = {"language": "kuery", "query": kql}
    return c


def c_unique(champ, libelle):
    return {"dataType": "number", "isBucketed": False, "label": libelle, "operationType": "unique_count",
            "params": {"emptyAsNull": True}, "sourceField": champ, "customLabel": True}


def c_temps(champ, intervalle):
    return {"dataType": "date", "isBucketed": True, "label": champ, "operationType": "date_histogram",
            "params": {"dropPartials": False, "includeEmptyRows": True, "interval": intervalle},
            "sourceField": champ}


def couche(colonnes, ordre):
    return {"columnOrder": ordre, "columns": colonnes, "ignoreGlobalFilters": False, "incompleteColumns": {},
            "sampling": 1}


def lens(nom, titre, vue_id, colonnes, ordre, visualisation, type_vis, kql=""):
    lid = uid(nom + "-couche")
    for v in ([visualisation] if "layers" not in visualisation else visualisation["layers"]):
        v["layerId"] = lid
    if type_vis == "lnsMetric":
        visualisation["layerId"] = lid
    etat = {"adHocDataViews": {}, "datasourceStates": {"formBased": {"layers": {lid: couche(colonnes, ordre)}},
                                                       "indexpattern": {"layers": {}}, "textBased": {"layers": {}}},
            "filters": [], "internalReferences": [], "query": {"language": "kuery", "query": kql},
            "visualization": visualisation}
    return {"attributes": {"description": "", "state": etat, "title": titre, "visualizationType": type_vis},
            "coreMigrationVersion": "8.8.0", "id": uid(nom), "managed": False,
            "references": [{"id": vue_id, "name": f"indexpattern-datasource-layer-{lid}", "type": "index-pattern"}],
            "type": "lens", "typeMigrationVersion": "8.9.0"}


COULEURS = {"assignments": [], "colorMode": {"type": "categorical"}, "paletteId": "default",
            "specialAssignments": [{"color": {"type": "loop"}, "rules": [{"type": "other"}], "touched": False}]}


def xy(nom, titre, vue_id, x, y, split=None, serie="bar", kql=""):
    """x = (id, colonne) ; y = [(id, colonne)] ; split = (id, colonne) ou None."""
    cols, ordre = {x[0]: x[1]}, [x[0]]
    if split:
        cols[split[0]] = split[1]
        ordre.append(split[0])
    for i, c in y:
        cols[i] = c
        ordre.append(i)
    couche_vis = {"accessors": [i for i, _ in y], "colorMapping": COULEURS, "layerType": "data", "position": "top",
                  "seriesType": serie, "showGridlines": False, "xAccessor": x[0]}
    if split:
        couche_vis["splitAccessor"] = split[0]
    vis = {"layers": [couche_vis], "legend": {"isVisible": True, "position": "right"},
           "preferredSeriesType": serie, "title": "Empty XY chart", "valueLabels": "show" if not split else "hide",
           "labelsOrientation": {"x": 0, "yLeft": 0, "yRight": 0}}
    return lens(nom, titre, vue_id, cols, ordre, vis, "lnsXY", kql)


def kpi(nom, titre, vue_id, col):
    i = uid(nom + "-m")
    vis = {"layerType": "data", "metricAccessor": i}
    return lens(nom, titre, vue_id, {i: col}, [i], vis, "lnsMetric")


def camembert(nom, titre, vue_id, groupe, mesure):
    vis = {"shape": "donut", "layers": [{"layerType": "data", "primaryGroups": [groupe[0]], "metrics": [mesure[0]],
                                         "numberDisplay": "percent", "categoryDisplay": "default",
                                         "legendDisplay": "default", "nestedLegend": False,
                                         "colorMapping": COULEURS}]}
    return lens(nom, titre, vue_id, {groupe[0]: groupe[1], mesure[0]: mesure[1]}, [groupe[0], mesure[0]], vis,
                "lnsPie")


def tableau(nom, titre, vue_id, colonnes, kql=""):
    vis = {"layerType": "data", "columns": [{"columnId": i, "isTransposed": False} for i, _ in colonnes],
           "rowHeight": "single", "headerRowHeight": "single"}
    return lens(nom, titre, vue_id, {i: c for i, c in colonnes}, [i for i, _ in colonnes], vis, "lnsDatatable", kql)


def k(nom):
    return uid("col-" + nom)


# ------------------------------------------------------------------ visualisations
def objets():
    M, R = VUES["mesures"]["id"], VUES["rejets"]["id"]
    MO, F, P = VUES["moniteurs"]["id"], VUES["fenetres"]["id"], VUES["patients"]["id"]
    o = []
    # --- KPI du tableau de bord 1
    o.append(kpi("kpi-mesures", "KPI - Mesures valides", M, c_count("Mesures valides")))
    o.append(kpi("kpi-patients", "KPI - Patients suivis", M, c_unique("patient_id", "Patients suivis")))
    o.append(kpi("kpi-taux", "KPI - Taux de mesures en alerte (%)", M,
                 c_metrique("average", "en_alerte_pct", "Mesures en alerte (%)", 1)))
    o.append(kpi("kpi-critiques", "KPI - Mesures critiques", M,
                 c_count("Mesures critiques", 'niveau_gravite : "critique"')))
    o.append(kpi("kpi-rejets", "KPI - Rejets qualité", R, c_count("Lignes rejetées")))
    # --- V1 taux d'alerte par service
    y = (k("v1y"), c_metrique("average", "en_alerte_pct", "Mesures en alerte (%)", 1))
    o.append(xy("v1", "Taux de mesures en alerte par service (%)", M,
                (k("v1x"), c_terms("service", 6, k("v1y"), "Service")), [y]))
    # --- V2 alertes dans le temps, par type
    o.append(xy("v2", "Alertes cliniques dans le temps, par type", M, (k("v2x"), c_temps("horodatage", "6h")),
                [(k("v2y"), c_count("Mesures"))], split=(k("v2s"), c_terms("alertes", 7, k("v2y"), "Type d'alerte")),
                serie="bar_stacked", kql='statut : "alerte"'))
    # --- V3 SpO2 moyenne par moniteur (les plus basses en premier)
    o.append(xy("v3", "SpO2 moyenne par moniteur (les 12 plus basses)", M,
                (k("v3x"), c_terms("dispositif_id", 12, k("v3y"), "Moniteur", sens="asc")),
                [(k("v3y"), c_metrique("average", "spo2", "SpO2 moyenne (%)", 1))], serie="bar_horizontal"))
    # --- V4 répartition par gravité
    o.append(camembert("v4", "Répartition des mesures par niveau de gravité", M,
                       (k("v4g"), c_terms("niveau_gravite", 5, k("v4m"), "Niveau de gravité")),
                       (k("v4m"), c_count("Mesures"))))
    # --- V5 types d'alerte par service
    o.append(xy("v5", "Types d'alerte par service", M, (k("v5x"), c_terms("service", 6, k("v5y"), "Service")),
                [(k("v5y"), c_count("Mesures en alerte"))],
                split=(k("v5s"), c_terms("alertes", 7, k("v5y"), "Type d'alerte")), serie="bar_stacked"))
    # --- V6 rejets par catégorie
    o.append(xy("v6", "Rejets qualité par catégorie d'anomalie", R,
                (k("v6x"), c_terms("categorie_anomalie", 6, k("v6y"), "Catégorie")),
                [(k("v6y"), c_count("Lignes rejetées"))]))
    # --- tableau de bord 2 : résultats Spark
    o.append(kpi("kpi-suspects", "KPI - Moniteurs suspects (Spark batch)", MO,
                 c_count("Moniteurs suspects", "suspect : true")))
    o.append(kpi("kpi-fenetres", "KPI - Fenêtres de 15 min calculées (streaming)", F,
                 c_count("Fenêtres par service", 'type : "service"')))
    o.append(kpi("kpi-depister", "KPI - Patients à dépister (GraphX)", P,
                 c_count("Contacts du cas index", "distance_cas_index >= 1")))
    o.append(tableau("t-moniteurs", "Moniteurs : SpO2 comparée aux autres moniteurs du service (score z)", MO, [
        (k("tm1"), c_terms("dispositif_id", 10, k("tm4"), "Moniteur", sens="asc")),
        (k("tm2"), c_metrique("max", "spo2_moy", "SpO2 moyenne", 2)),
        (k("tm3"), c_metrique("max", "ecart", "Écart (points)", 2)),
        (k("tm4"), c_metrique("min", "z", "Score z", 2)),
        (k("tm5"), c_metrique("max", "pct_alerte", "% en alerte", 1))]))
    o.append(xy("g-flux", "Streaming : taux d'alerte par service (fenêtres de 15 min)", F,
                (k("gfx"), c_temps("debut", "15m")),
                [(k("gfy"), c_metrique("average", "taux_alerte_pct", "Taux d'alerte (%)", 1))],
                split=(k("gfs"), c_terms("service", 6, k("gfy"), "Service")), serie="line", kql='type : "service"'))
    o.append(xy("g-alarmes", "Streaming : alarmes techniques par moniteur", F,
                (k("gax"), c_terms("dispositif_id", 8, k("gay"), "Moniteur")),
                [(k("gay"), c_metrique("sum", "nb_alarmes_techniques", "Alarmes techniques", 0))],
                kql='type : "moniteur"'))
    o.append(tableau("t-depistage", "GraphX : patients à dépister autour du cas index", P, [
        (k("td1"), c_terms("patient_id", 20, k("td2"), "Patient", sens="asc")),
        (k("td2"), c_metrique("min", "distance_cas_index", "Distance", 0)),
        (k("td3"), c_metrique("max", "recouvrement_h", "Cohabitation (h)", 1)),
        (k("td4"), c_metrique("max", "evenements_flux", "Événements dans le flux", 0))],
        kql="distance_cas_index >= 0"))
    o.append(xy("g-pagerank", "GraphX : les 10 patients les plus importants (PageRank)", P,
                (k("gpx"), c_terms("patient_id", 10, k("gpy"), "Patient")),
                [(k("gpy"), c_metrique("max", "pagerank", "PageRank", 3))], serie="bar_horizontal"))
    return o


# ------------------------------------------------------------------ tableaux de bord
def tableau_de_bord(nom, titre, description, placements, controles=None, temps=None):
    panneaux, refs = [], []
    for n, (obj_id, x, y, w, h, titre_panneau) in enumerate(placements):
        pi = uid(f"{nom}-panneau-{n}")
        conf = {"savedObjectId": obj_id, "enhancements": {"dynamicActions": {"events": []}}}
        if titre_panneau:
            conf["title"] = titre_panneau
        panneaux.append({"type": "lens", "panelIndex": pi, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pi},
                         "embeddableConfig": conf, "panelRefName": f"panel_{pi}"})
        refs.append({"name": f"{pi}:panel_{pi}", "type": "lens", "id": obj_id})
    ctrl = {}
    for n, (champ, libelle, vue_id) in enumerate(controles or []):
        cid = uid(f"{nom}-controle-{champ}")
        ctrl[cid] = {"order": n, "width": "medium", "grow": True, "type": "optionsListControl",
                     "explicitInput": {"id": cid, "fieldName": champ, "title": libelle, "dataViewId": vue_id,
                                       "selectedOptions": [], "searchTechnique": "prefix",
                                       "sort": {"by": "_count", "direction": "desc"}}}
        refs.append({"name": f"controlGroup_{cid}:optionsListDataView", "type": "index-pattern", "id": vue_id})
    a = {"title": titre, "description": description,
         "controlGroupInput": {"chainingSystem": "HIERARCHICAL", "controlStyle": "oneLine",
                               "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                                       "ignoreTimerange": False,
                                                                       "ignoreValidations": False}),
                               "panelsJSON": json.dumps(ctrl), "showApplySelections": False},
         "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"filter": [], "query": {"query": "",
                                                                                         "language": "kuery"}})},
         "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                    "syncTooltips": False, "hidePanelTitles": False}),
         "panelsJSON": json.dumps(panneaux, ensure_ascii=False), "timeRestore": bool(temps), "version": 1}
    if temps:
        a["timeFrom"], a["timeTo"] = temps
        a["refreshInterval"] = {"pause": True, "value": 0}
    return {"attributes": a, "coreMigrationVersion": "8.8.0", "id": uid(nom), "managed": False,
            "references": refs, "type": "dashboard", "typeMigrationVersion": "10.3.0"}


def main():
    sortie = sys.argv[1] if len(sys.argv) > 1 else "tableaux_de_bord.ndjson"
    o = objets()
    i = {x["attributes"]["title"]: x["id"] for x in o}
    M, R = VUES["mesures"]["id"], VUES["rejets"]["id"]
    periode = ("2026-09-30T00:00:00.000Z", "2026-10-09T00:00:00.000Z")
    periode_flux = ("2026-10-07T23:30:00.000Z", "2026-10-08T04:45:00.000Z")   # durée du flux rejoué (~4 h 30)
    d1 = tableau_de_bord(
        "tdb-surveillance", "Projet final - Surveillance des signes vitaux",
        "Vue d'ensemble des 47 600 mesures valides et des 2 400 rejets (1er au 7 octobre 2026) : charge, état "
        "clinique des services, moniteurs à vérifier, qualité des données.",
        [(i["KPI - Mesures valides"], 0, 0, 10, 7, "Mesures valides"),
         (i["KPI - Patients suivis"], 10, 0, 9, 7, "Patients suivis"),
         (i["KPI - Taux de mesures en alerte (%)"], 19, 0, 10, 7, "Taux de mesures en alerte (%)"),
         (i["KPI - Mesures critiques"], 29, 0, 9, 7, "Mesures critiques"),
         (i["KPI - Rejets qualité"], 38, 0, 10, 7, "Lignes rejetées (qualité)"),
         (i["Taux de mesures en alerte par service (%)"], 0, 7, 24, 13, None),
         (i["Alertes cliniques dans le temps, par type"], 24, 7, 24, 13, None),
         (i["SpO2 moyenne par moniteur (les 12 plus basses)"], 0, 20, 24, 14, None),
         (i["Répartition des mesures par niveau de gravité"], 24, 20, 24, 14, None),
         (i["Types d'alerte par service"], 0, 34, 24, 14, None),
         (i["Rejets qualité par catégorie d'anomalie"], 24, 34, 24, 14, None)],
        controles=[("service", "Service", M), ("niveau_gravite", "Niveau de gravité", M),
                   ("dispositif_id", "Moniteur", M)], temps=periode)
    d2 = tableau_de_bord(
        "tdb-spark", "Projet final - Résultats Spark (batch, streaming, GraphX)",
        "Résultats des traitements Spark réindexés dans Elasticsearch : moniteurs suspects (batch), indicateurs "
        "du flux par fenêtre de 15 minutes (Structured Streaming), patients à dépister et PageRank (GraphX).",
        [(i["KPI - Moniteurs suspects (Spark batch)"], 0, 0, 16, 7, "Moniteurs suspects (batch)"),
         (i["KPI - Fenêtres de 15 min calculées (streaming)"], 16, 0, 16, 7, "Fenêtres du flux (15 min)"),
         (i["KPI - Patients à dépister (GraphX)"], 32, 0, 16, 7, "Contacts du cas index (GraphX)"),
         (i["Moniteurs : SpO2 comparée aux autres moniteurs du service (score z)"], 0, 7, 24, 14, None),
         (i["Streaming : taux d'alerte par service (fenêtres de 15 min)"], 24, 7, 24, 14, None),
         (i["Streaming : alarmes techniques par moniteur"], 0, 21, 24, 14, None),
         (i["GraphX : patients à dépister autour du cas index"], 24, 21, 24, 14, None),
         (i["GraphX : les 10 patients les plus importants (PageRank)"], 0, 35, 48, 13, None)],
        controles=[("service", "Service", VUES["fenetres"]["id"])], temps=periode_flux)
    with open(sortie, "w", encoding="utf-8") as f:
        for v in VUES.values():
            f.write(json.dumps(vue(v), ensure_ascii=False) + "\n")
        for x in o + [d1, d2]:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    print(f"{sortie} : {len(VUES)} vues de données, {len(o)} visualisations, 2 tableaux de bord")


if __name__ == "__main__":
    main()
