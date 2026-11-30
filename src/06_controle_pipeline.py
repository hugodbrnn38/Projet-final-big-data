"""INF6303 - Projet de session - Étape 6 : contrôle de bout en bout  [FOURNI]

Compare les volumes à chaque étape du pipeline et produit resultats/controle.json :
  - Kafka         : messages par partition (repérer une partition chaude) ;
  - HDFS          : zone brute et zone nettoyée (taux de rejet du nettoyage, doublons) ;
  - MongoDB       : documents par collection ;
  - Cohérence     : la somme des courses des fenêtres de MongoDB (requête A) est comparée
                    au comptage en lots de la zone nettoyée sur la même période.
                    Après un arrêt et une relance de l'étape 3, les deux nombres doivent
                    rester égaux, aux retards rejetés par le watermark près ;
  - Latence et watermark : synthèse des collections « latence » et « progression ».

Lancement (dans le conteneur spark) :
  spark-submit 06_controle_pipeline.py --depuis 2026-04-24
  (--depuis : début de la période rejouée en mode demo)
"""
import argparse
import json
from datetime import datetime

from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (KAFKA, MONGO_BASE, MONGO_URI, RESULTATS, TOPIC, lire_brute,
                    lire_nettoyee)

p = argparse.ArgumentParser()
p.add_argument("--depuis", default="2026-04-24")
args = p.parse_args()

spark = SparkSession.builder.appName("06-controle").getOrCreate()
controle = {"date_du_controle": datetime.now().isoformat(timespec="seconds")}

# Kafka : lecture EN LOTS de tout le topic
kafka = (spark.read.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
par_partition = {r["partition"]: r["count"]
                 for r in kafka.groupBy("partition").count().collect()}
controle["kafka"] = {"messages": sum(par_partition.values()),
                     "messages_par_partition": dict(sorted(par_partition.items()))}

# HDFS
n_brute = lire_brute(spark).count()
nettoyee = lire_nettoyee(spark)
n_nettoyee = nettoyee.count()
n_distinctes = nettoyee.select("course_id").distinct().count()
controle["hdfs"] = {"zone_brute": n_brute, "zone_nettoyee": n_nettoyee,
                    "zone_nettoyee_course_id_distincts": n_distinctes,
                    "taux_rejet_nettoyage_pct": round(100 * (1 - n_nettoyee / max(n_brute, 1)), 2)}

# MongoDB
base = MongoClient(MONGO_URI)[MONGO_BASE]
controle["mongodb"] = {c: base[c].count_documents({}) for c in base.list_collection_names()}

# Cohérence flux / lots sur la période rejouée
depuis = datetime.strptime(args.depuis, "%Y-%m-%d")
somme_flux = sum(d.get("nb_courses", 0) for d in base["indicateurs_15min"].find({"debut": {"$gte": depuis}}))
compte_lots = (nettoyee.filter(F.col("fin") >= args.depuis)
               .select("course_id").distinct().count())
controle["coherence_depuis_" + args.depuis] = {
    "somme_nb_courses_mongodb": somme_flux,
    "courses_zone_nettoyee": compte_lots,
    "ecart": compte_lots - somme_flux}

# Latence et watermark
latences = list(base["latence"].find({}, {"_id": 0, "mediane_ms": 1, "p95_ms": 1}))
if latences:
    med = sorted(x["mediane_ms"] for x in latences)
    p95 = sorted(x["p95_ms"] for x in latences)
    controle["latence_ms"] = {"micro_lots": len(latences),
                              "mediane_des_medianes": med[len(med) // 2],
                              "mediane_des_p95": p95[len(p95) // 2]}
controle["rejetees_par_watermark"] = []
for nom in sorted(c for c in base.list_collection_names() if c.startswith("progression")):
    for r in base[nom].aggregate([
            {"$group": {"_id": {"requete": "$requete", "watermark": "$watermark"},
                        "rejetees": {"$sum": "$rejetees_par_watermark_dernier_lot"}}}]):
        controle["rejetees_par_watermark"].append(
            {"collection": nom, "requete": r["_id"]["requete"],
             "watermark": r["_id"]["watermark"], "rejetees_approx": r["rejetees"]})

print(json.dumps(controle, indent=2, ensure_ascii=False, default=str))
with open(f"{RESULTATS}/controle.json", "w", encoding="utf-8") as f:
    json.dump(controle, f, indent=2, ensure_ascii=False, default=str)
print("Contrôle écrit dans resultats/controle.json")
