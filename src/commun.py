"""INF6303 - Projet de session - Fonctions communes à tous les programmes Spark

Ce module est importé par les programmes 02 à 06. Une règle écrite ici
(par exemple le nettoyage) s'applique donc partout de la même façon.

  TODO 1 (fonction nettoyer, conditions anomalies) : complété par P2.
  Le reste est FOURNI.
"""
import os
import json
import hashlib

from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)

# ---------------------------------------------------------------------------
# TODO 0 - Mandat de votre groupe (attribué par le professeur) : "M1" à "M8"
# ---------------------------------------------------------------------------
MANDAT = "M6"

# Cible du modèle de chaque mandat (voir l'énoncé)
MANDATS = {"M1": "duree", "M2": "total", "M3": "vitesse", "M4": "tarif_km",
           "M5": "longue", "M6": "lente", "M7": "duree", "M8": "longue"}

# ---------------------------------------------------------------------------
# Emplacements
# ---------------------------------------------------------------------------
KAFKA = "kafka:9092"
TOPIC = "courses"
HDFS = "hdfs://namenode:9000/projet"
ZONE_BRUTE = f"{HDFS}/brute"                 # messages tels que reçus
ZONE_NETTOYEE = f"{HDFS}/nettoyee"           # courses valides, JSON partitionné par date
MODELE = f"{HDFS}/modeles/{MANDAT}"          # modèle MLlib entraîné (étape 05)
CHECKPOINTS = f"{HDFS}/checkpoints"          # un sous-dossier par requête en continu
ZONES_CSV = "file:///projet/data/zones.csv"   # disque du conteneur (fs.defaultFS = HDFS)
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://elasticsearch:9200")
RESULTATS = "/projet/resultats"

# ---------------------------------------------------------------------------
# Schéma EXPLICITE des messages Kafka (voir 01_producteur.py)
# ---------------------------------------------------------------------------
SCHEMA = StructType([
    StructField("course_id", LongType()),
    StructField("vendeur", IntegerType()),
    StructField("debut", TimestampType()),        # heure locale (Gatineau–Ottawa)
    StructField("fin", TimestampType()),          # temps de l'événement
    StructField("passagers", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("zone_depart", IntegerType()),
    StructField("zone_arrivee", IntegerType()),
    StructField("type_paiement", IntegerType()),
    StructField("tarif", DoubleType()),
    StructField("pourboire", DoubleType()),
    StructField("frais", DoubleType()),
    StructField("total", DoubleType()),
    StructField("retarde", BooleanType()),
    StructField("ts_envoi", TimestampType()),     # heure de publication (UTC)
])


SCHEMA_BRUTE = StructType([
    StructField("cle", StringType()),
    StructField("json", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("ts_kafka", TimestampType()),
])


def lire_kafka(spark, depart="earliest", max_par_lot=100000):
    """Flux brut lu dans Kafka (colonnes key, value, partition, offset, timestamp...)."""
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", TOPIC)
            .option("startingOffsets", depart)
            .option("maxOffsetsPerTrigger", max_par_lot)
            .option("failOnDataLoss", "false")
            .load())


def analyser(brut):
    """Transforme le JSON en colonnes typées. Un message illisible donne course_id nul."""
    return (brut
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("c"),
                    F.col("partition"), F.col("offset"))
            .select("c.*", "partition", "offset"))


# ---------------------------------------------------------------------------
# TODO 1 - Règles de qualité des données
# ---------------------------------------------------------------------------
# Seuils établis à partir de l'exploration de la zone brute (programme 04) :
#  - durée : la traîne naturelle s'éteint vers 4 h (41 398 courses entre 1 et 2 h, 1 738
#    entre 2 et 3 h, 109 entre 3 et 4 h), puis un plateau artificiel d'environ 60 courses
#    par heure s'étend jusqu'à 29 h, avec des durées en heures rondes : « debut » corrompu ;
#  - distance : aucune course entre 69 et 300 km ; au-delà (jusqu'à 8 998 km), compteur faux ;
#  - vitesse : au-delà de 120 km/h, la course est physiquement impossible en ville.
DUREE_MAX_MIN = 240
DISTANCE_MAX_KM = 100
VITESSE_MAX_KMH = 120
MONTANTS = ["tarif", "pourboire", "frais", "total"]


def _duree_secondes():
    return F.unix_timestamp("fin") - F.unix_timestamp("debut")


def anomalies():
    """Conditions d'anomalie, partagées par nettoyer() et par l'exploration du programme 04.

    Retourne {nom: (action, condition)} ; action vaut « rejet » (la course est écartée)
    ou « correction » (la valeur fautive est corrigée ou mise à null, la course est gardée).
    """
    duree = _duree_secondes()
    dist = F.col("distance_km")
    return {
        # Rejets : l'heure de fin (temps de l'événement) ou la durée n'est pas fiable
        "message_illisible": ("rejet", F.col("course_id").isNull()),
        "fin_absente": ("rejet", F.col("fin").isNull()),
        "debut_absent": ("rejet", F.col("debut").isNull()),
        "duree_non_positive": ("rejet", duree <= 0),
        "duree_excessive": ("rejet", duree > DUREE_MAX_MIN * 60),
        # Corrections : la course a eu lieu, seule une mesure est fautive
        "montant_negatif": ("correction", (F.col("tarif") < 0) | (F.col("pourboire") < 0)
                            | (F.col("frais") < 0) | (F.col("total") < 0)),
        "distance_absente": ("correction", dist.isNull() | F.isnan(dist)),
        "distance_nulle": ("correction", dist <= 0),
        "distance_excessive": ("correction", dist > DISTANCE_MAX_KM),
        "vitesse_impossible": ("correction", (duree > 0) & (dist <= DISTANCE_MAX_KM)
                               & (dist * 3600.0 / duree > VITESSE_MAX_KMH)),
        "passagers_absent": ("correction", F.col("passagers").isNull()),
        "passagers_zero": ("correction", F.col("passagers") <= 0),
    }


def nettoyer(courses):
    """Retourne uniquement les courses jugées valides, avec les valeurs fautives corrigées.

    Règles (constats et volumes : resultats/analyse_lots.json, section « qualite ») :
      R1 rejet       message illisible, ou heure de fin absente                 [fourni]
      R2 rejet       heure de début absente
      R3 rejet       durée <= 0 (début après la fin) ou durée > DUREE_MAX_MIN :
                     les horodatages ne sont pas fiables, donc la fenêtre non plus
      R4 correction  montant négatif -> valeur absolue (inversion de signe observée :
                     total = -(|tarif| + pourboire + frais))
      R5 correction  distance absente, nulle, > DISTANCE_MAX_KM ou donnant une vitesse
                     > VITESSE_MAX_KMH -> null : la course compte dans les volumes et le
                     revenu, mais pas dans les vitesses (sinon une distance 0 ferait une
                     fausse course « lente » pour M6)
      R6 correction  passagers <= 0 -> null (caracteristiques() remplace null par 1)

    Toutes les règles portent sur une course à la fois (aucun état) : elles s'appliquent
    à l'identique en continu (02, 03) et en lots (04, 05). Les doublons de course_id,
    qui exigeraient un état en continu, sont retirés en lots (dropDuplicates en 04 et 05).
    """
    duree = _duree_secondes()
    dist = F.col("distance_km")
    distance_valide = (dist.isNotNull() & ~F.isnan(dist)
                       & (dist > 0) & (dist <= DISTANCE_MAX_KM)
                       & (dist * 3600.0 / duree <= VITESSE_MAX_KMH))
    courses = (courses
               .filter(F.col("course_id").isNotNull())
               .filter(F.col("fin").isNotNull())
               # TODO 1
               .filter(F.col("debut").isNotNull())
               .filter((duree > 0) & (duree <= DUREE_MAX_MIN * 60))
               .withColumn("distance_km", F.when(distance_valide, dist))
               .withColumn("passagers", F.when(F.col("passagers") > 0, F.col("passagers"))))
    for m in MONTANTS:
        courses = courses.withColumn(m, F.abs(F.col(m)))
    return courses


# ---------------------------------------------------------------------------
# Caractéristiques du modèle : LES MÊMES à l'entraînement (05) et dans le flux (03)
# ---------------------------------------------------------------------------
CARACTERISTIQUES = ["distance_km", "heure", "jour_semaine", "passagers_c",
                    "zone_depart", "zone_arrivee"]


def caracteristiques(courses):
    """Ajoute les variables du modèle et la colonne « cible » propre au mandat.

    Les caractéristiques ne décrivent que ce qui est connu à la prise en charge :
    trajet demandé (zones, distance prévue), heure, jour et nombre de passagers.
    """
    duree = (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0
    vitesse = F.col("distance_km") / (duree / 60.0)
    cibles = {
        "duree": duree,                                         # minutes
        "total": F.col("total"),                                # dollars
        "vitesse": vitesse,                                     # km/h
        "tarif_km": F.col("tarif") / F.col("distance_km"),      # dollars par km
        "longue": (duree > 30).cast("double"),                  # 1 = plus de 30 minutes
        "lente": (vitesse < 15).cast("double"),                 # 1 = moins de 15 km/h
    }
    return (courses
            .withColumn("heure", F.hour("debut").cast("double"))
            .withColumn("jour_semaine", F.dayofweek("debut").cast("double"))
            .withColumn("passagers_c", F.coalesce(F.col("passagers"), F.lit(1)).cast("double"))
            .withColumn("duree_min", duree)
            .withColumn("cible", cibles[cible_du_mandat()[0]].cast("double")))


def cible_du_mandat():
    """Retourne (nom de la cible, "regression" ou "classification")."""
    if MANDAT not in MANDATS:
        raise SystemExit("TODO 0 : indiquez le mandat de votre groupe (M1 à M8) "
                         "dans la variable MANDAT de src/commun.py.")
    nom = MANDATS[MANDAT]
    return nom, ("classification" if nom in ("longue", "lente") else "regression")


# ---------------------------------------------------------------------------
# Application du modèle (P4, TODO 5) : le MÊME contrat à l'entraînement et dans le flux
# ---------------------------------------------------------------------------
# Le PipelineModel enregistré par 05_entrainement_modele.py attend les colonnes
# produites par caracteristiques() : distance_km, heure, jour_semaine, passagers_c,
# zone_depart et zone_arrivee. Il ne faut pas appeler transform() sur le schéma brut.


def charger_modele(chemin=None):
    """Charge le PipelineModel du mandat (HDFS), entraîné par 05_entrainement_modele.py."""
    from pyspark.ml import PipelineModel
    return PipelineModel.load(chemin or MODELE)


def appliquer_modele(courses, modele):
    """Applique le modèle à des courses nettoyées, en lots ou en Structured Streaming.

    Entrée : courses au schéma SCHEMA (après nettoyer), lot ou flux.
    Les variables sont recalculées par caracteristiques(), donc identiques à l'entraînement
    et limitées à ce qui est connu à la prise en charge. La colonne « cible » est la valeur
    réelle, connue seulement en fin de course : elle sert à évaluer, elle n'est pas une
    variable du modèle.

    Sortie : colonnes d'origine, plus « prediction » (1.0 = course lente pour M6),
    « probability » et « rawPrediction ». Les courses sans distance exploitable sont
    écartées par l'assembleur, comme pendant l'entraînement : une distance nulle ou
    neutralisée ne doit pas être prédite comme lente.
    """
    return modele.transform(caracteristiques(courses))


def predire_cible(courses, modele):
    """Retourne le temps de l'événement, la cible réelle et la prédiction.

    Colonnes : fin, cible, prediction. Ce sous-ensemble suffit à P3 pour agréger
    la qualité du modèle sans transporter le vecteur de caractéristiques.
    """
    return appliquer_modele(courses, modele).select("fin", "cible", "prediction")


def agregat_qualite_classification(courses, modele, watermark, fenetre="15 minutes"):
    """Qualité du classifieur par fenêtre, pour la requête « erreur_modele » de P3.

    « courses » ne doit pas déjà porter de watermark : il est posé ici sur « fin »,
    le temps de l'événement, avec la durée choisie par P3 (comparaison de watermarks).
    Colonnes produites, celles attendues par le tableau de bord :
    debut, nb_courses, cible_reelle_moy, prediction_moy, exactitude.
    nb_courses ne compte que les courses pour lesquelles une prédiction a été émise.
    """
    predictions = predire_cible(courses, modele)
    return (predictions
            .withWatermark("fin", watermark)
            .groupBy(F.window("fin", fenetre).alias("f"))
            .agg(F.count("*").alias("nb_courses"),
                 F.round(F.avg("cible"), 4).alias("cible_reelle_moy"),
                 F.round(F.avg("prediction"), 4).alias("prediction_moy"),
                 F.round(F.avg((F.col("cible") == F.col("prediction")).cast("double")), 4)
                  .alias("exactitude"))
            .select(F.col("f.start").alias("debut"),
                    "nb_courses", "cible_reelle_moy", "prediction_moy", "exactitude"))


def lire_brute(spark):
    """Zone brute de HDFS (lecture en lots) : messages tels que reçus."""
    return spark.read.schema(SCHEMA_BRUTE).json(ZONE_BRUTE)


def lire_nettoyee(spark):
    """Zone nettoyée de HDFS (lecture en lots), avec le schéma explicite."""
    return spark.read.schema(SCHEMA).json(ZONE_NETTOYEE)


def lire_zones(spark):
    """Table de référence des 49 zones (jointure flux-statique)."""
    return (spark.read.option("header", True).csv(ZONES_CSV)
            .select(F.col("zone_id").cast("int").alias("zone_id"),
                    F.col("secteur"),
                    F.col("zone")))


# ---------------------------------------------------------------------------
# Écriture dans Elasticsearch (vue de service) avec foreachBatch
# ---------------------------------------------------------------------------
_client = None


def client_elastic():
    global _client
    if _client is None:
        from elasticsearch import Elasticsearch
        _client = Elasticsearch(ELASTICSEARCH_URL, request_timeout=60)
    return _client


def identifiant_document(document, colonnes_cle):
    """Clé stable, sans ambiguïté de séparateur et indépendante du micro-lot."""
    valeurs = [document[c] for c in colonnes_cle]
    return hashlib.sha256(json.dumps(valeurs, ensure_ascii=False,
                                    separators=(",", ":")).encode("utf-8")).hexdigest()


def ecrire_elastic(index, colonnes_cle):
    """Remplace les documents agrégés par clé métier ; les erreurs remontent à Spark."""
    def ecrire(lot, id_lot):
        from elasticsearch import helpers
        # Spark sérialise les timestamps en UTC, sans ambiguïté liée au fuseau Python.
        lignes = lot.select(F.to_json(F.struct(*lot.columns), {
            "timeZone": "UTC", "ignoreNullFields": "false"
        }).alias("document"))

        def actions():
            for ligne in lignes.toLocalIterator():
                doc = json.loads(ligne.document)
                doc["id_lot"] = int(id_lot)
                yield {"_op_type": "index", "_index": index,
                       "_id": identifiant_document(doc, colonnes_cle), "_source": doc}

        helpers.bulk(client_elastic(), actions(), raise_on_error=True,
                     raise_on_exception=True, max_retries=3)
    return ecrire


def ajouter_document(index, document, colonnes_cle):
    """Indexe une mesure avec une clé stable (latence ou progression)."""
    client_elastic().index(index=index,
                           id=identifiant_document(document, colonnes_cle),
                           document=document)
