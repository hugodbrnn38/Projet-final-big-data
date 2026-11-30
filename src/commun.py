"""INF6303 - Projet de session - Fonctions communes à tous les programmes Spark

Ce module est importé par les programmes 02 à 06. Une règle écrite ici
(par exemple le nettoyage) s'applique donc partout de la même façon.

  À COMPLÉTER : TODO 0 (numéro de mandat) et TODO 1 (fonction nettoyer).
  Le reste est FOURNI.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)

# ---------------------------------------------------------------------------
# TODO 0 - Mandat de votre groupe (attribué par le professeur) : "M1" à "M8"
# ---------------------------------------------------------------------------
MANDAT = "M0"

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
ZONES_CSV = "/projet/data/zones.csv"
MONGO_URI = "mongodb://inf6303:inf6303@mongo:27017/?authSource=admin"
MONGO_BASE = "projet"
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
def nettoyer(courses):
    """Retourne uniquement les courses jugées valides.

    Fourni : les messages illisibles et les courses sans heure de fin sont écartés.
    À COMPLÉTER : vos règles, établies à partir de votre exploration de la zone brute
    (TODO 4, programme 04) et justifiées dans le rapport.
    """
    return (courses
            .filter(F.col("course_id").isNotNull())
            .filter(F.col("fin").isNotNull())
            # TODO 1
            )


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
# Écriture dans MongoDB (vue de service) avec foreachBatch
# ---------------------------------------------------------------------------
_client = None


def _mongo():
    global _client
    if _client is None:
        from pymongo import MongoClient
        _client = MongoClient(MONGO_URI)
    return _client[MONGO_BASE]


def ecrire_mongo(collection, colonnes_cle):
    """Fabrique une fonction pour foreachBatch.

    Chaque ligne du micro-lot devient un document MongoDB dont l'identifiant _id est
    construit à partir de colonnes_cle (par exemple le début de fenêtre et la zone).
    L'écriture est une mise à jour avec upsert : si Spark rejoue un micro-lot après
    une panne, le document est REMPLACÉ, jamais compté deux fois (idempotence).
    """
    def ecrire(lot, id_lot):
        from pymongo import UpdateOne
        lignes = lot.collect()                      # résultats agrégés : peu de lignes
        if not lignes:
            return
        operations = []
        for ligne in lignes:
            doc = ligne.asDict()
            doc["_id"] = "|".join(str(doc[c]) for c in colonnes_cle)
            doc["id_lot"] = id_lot
            operations.append(UpdateOne({"_id": doc["_id"]}, {"$set": doc}, upsert=True))
        _mongo()[collection].bulk_write(operations, ordered=False)
    return ecrire


def ajouter_document(collection, document):
    """Ajoute un document isolé (mesures de latence, résultats)."""
    _mongo()[collection].insert_one(document)
