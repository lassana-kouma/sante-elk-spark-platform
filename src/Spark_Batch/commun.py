# -*- coding: utf-8 -*-
"""
TP6 - Éléments communs aux trois composantes (batch, streaming, graphe)
SOMDA Mwingoum Yanis Fadel / KOUMA Lassana

Convention d'identifiants (identique dans tout le projet, du TP4 au TP6) :
  mesure       MES-nnnnnn    (historique, attribué par la source)
  patient      PAT-nnnnn
  moniteur     MON-<SVC>-nn  (SVC = code du service, nn = numéro de lit)
  chambre      <SVC>-<étage><lit>   ex. GER-204
  service      nom du référentiel (Cardiologie, Réanimation, Urgences, Pneumologie, Gériatrie, Médecine interne)
  événement    EVT-nnnnnnn   (flux temps réel)
Sommets GraphX (identifiant Long, déterministe, dérivé de l'identifiant métier) :
  patient  1 000 000 + n   |  moniteur 2 000 000 + 100 x rang_service + lit
  chambre  3 000 000 + 1000 x rang_service + numéro   |  service 4 000 000 + rang_service
"""
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, StringType,
                               StructField, StructType)

SERVICES = ["Cardiologie", "Réanimation", "Urgences", "Pneumologie", "Gériatrie", "Médecine interne"]
CODES = {"Cardiologie": "CAR", "Réanimation": "REA", "Urgences": "URG", "Pneumologie": "PNE",
         "Gériatrie": "GER", "Médecine interne": "MED"}
RANG = {code: i + 1 for i, code in enumerate(["CAR", "REA", "URG", "PNE", "GER", "MED"])}

# Schéma des mesures historiques (types du mapping sante-mesures-v2 du TP5)
SCHEMA_MESURES = StructType([
    StructField("mesure_id", StringType()), StructField("patient_id", StringType()),
    StructField("sexe", StringType()), StructField("age", IntegerType()),
    StructField("service", StringType()), StructField("chambre", StringType()),
    StructField("dispositif_id", StringType()), StructField("horodatage", StringType()),
    StructField("frequence_cardiaque", IntegerType()), StructField("spo2", IntegerType()),
    StructField("tension_systolique", IntegerType()), StructField("tension_diastolique", IntegerType()),
    StructField("pression_arterielle_moyenne", DoubleType()), StructField("temperature", DoubleType()),
    StructField("frequence_respiratoire", IntegerType()), StructField("sous_oxygene", BooleanType()),
    StructField("commentaire_soignant", StringType()), StructField("statut", StringType()),
    StructField("alertes", ArrayType(StringType())), StructField("nb_alertes", IntegerType()),
    StructField("niveau_gravite", StringType()), StructField("corrections", ArrayType(StringType())),
    StructField("empreinte", StringType()), StructField("execution_id", StringType()),
])

# Schéma des rejets (sante-rejets : valeurs brutes conservées en texte)
SCHEMA_REJETS = StructType([
    StructField("mesure_id", StringType()), StructField("patient_id", StringType()),
    StructField("service", StringType()), StructField("horodatage", StringType()),
    StructField("categorie_anomalie", ArrayType(StringType())), StructField("motifs_rejet", ArrayType(StringType())),
    StructField("champs_en_erreur", ArrayType(StringType())), StructField("nb_anomalies", IntegerType()),
    StructField("ligne_brute", StringType()), StructField("execution_id", StringType()),
])

# Schéma d'un événement du flux : tout est lu en texte, puis converti avec try_cast
# (une valeur mal typée donne une valeur nulle détectée par la validation, pas une erreur)
SCHEMA_EVENEMENT = StructType([StructField(c, StringType()) for c in [
    "event_id", "type", "event_time", "patient_id", "dispositif_id", "service", "fc", "spo2", "tas",
    "tad", "temperature", "fr", "alarme", "action", "emis_le"]])
TYPES_EVENEMENT = ["mesure_vitale", "alarme_technique", "evenement_patient", "controle"]

# Plages de vraisemblance (identiques au contrôle qualité Logstash du TP4/TP5)
LIMITES = {"fc": (20, 250), "spo2": (50, 100), "tas": (50, 260), "tad": (20, 160),
           "temperature": (30.0, 44.0), "fr": (4, 60)}


def en_timestamp(col):
    """Texte ISO 8601 -> timestamp ; valeur nulle (et non erreur) si invalide."""
    return F.try_to_timestamp(col) if hasattr(F, "try_to_timestamp") else F.to_timestamp(col)


def alerte_clinique(fc, spo2, tas, temp, fr):
    """Règle d'alerte du TP4 (même seuils que le pipeline Logstash) -> colonne booléenne."""
    return ((fc > 120) | (fc < 50) | (spo2 < 92) | (tas >= 160) | (tas < 90) | (temp >= 38.5) | (temp < 35.5)
            | (F.coalesce(fr, F.lit(0)) > 24))


def _carte(d):
    return F.create_map([F.lit(x) for kv in d.items() for x in kv])


def _cherche(carte, cle):
    """Lecture d'une table de correspondance ; valeur nulle (et non erreur en mode ANSI de Spark 4) si la clé est absente."""
    return F.try_element_at(carte, cle) if hasattr(F, "try_element_at") else carte[cle]


def _entier(col, motif):
    """Partie numérique d'un identifiant ; nulle si l'identifiant ne respecte pas la convention."""
    return F.expr(f"try_cast(nullif(regexp_extract({col}, '{motif}', 1), '') AS BIGINT)")


def id_patient(col):
    return (F.lit(1000000) + _entier(col, r"^PAT-([0-9]+)$")).cast("long")


def id_moniteur(col):
    rang = _cherche(_carte(RANG), F.regexp_extract(col, r"^MON-([A-Z]{3})-[0-9]+$", 1))
    return (F.lit(2000000) + rang * 100 + _entier(col, r"^MON-[A-Z]{3}-([0-9]+)$")).cast("long")


def id_chambre(col):
    rang = _cherche(_carte(RANG), F.regexp_extract(col, r"^([A-Z]{3})-[0-9]+$", 1))
    return (F.lit(3000000) + rang * 1000 + _entier(col, r"^[A-Z]{3}-([0-9]+)$")).cast("long")


def id_service(col):
    return (F.lit(4000000) + _cherche(_carte(RANG), _cherche(_carte(CODES), F.col(col) if isinstance(col, str) else col))).cast("long")


def session(nom, partitions=4):
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.appName(nom)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", str(partitions))
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    return s


def titre(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78, flush=True)
