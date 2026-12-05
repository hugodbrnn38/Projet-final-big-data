"""INF6303 - Projet de session - Étape 6 : contrôle de bout en bout  [FOURNI]

Compare les volumes à chaque étape du pipeline et produit resultats/controle.json :
  - Kafka         : messages par partition (repérer une partition chaude) ;
  - HDFS          : zone brute et zone nettoyée (taux de rejet du nettoyage, doublons) ;
  - Elasticsearch       : documents par index ;
  - Cohérence     : la somme des courses des fenêtres d’Elasticsearch (requête A) est comparée
                    au comptage en lots de la zone nettoyée sur la même période.
                    Comparer après stabilisation des flux, en tenant compte des doublons,
                    des périodes réellement consommées et des retards ;
  - Latence et watermark : synthèse des index « latence » et « progression ».

Lancement (dans le conteneur spark) :
  spark-submit 06_controle_pipeline.py --depuis 2026-04-24
  (--depuis : début de la période rejouée en mode demo)
"""
import argparse
import json
from datetime import datetime

from elasticsearch import helpers
from zoneinfo import ZoneInfo
from statistics import median
import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (KAFKA, client_elastic, RESULTATS, TOPIC, lire_brute,
                    lire_nettoyee)

p = argparse.ArgumentParser()
p.add_argument("--depuis", default="2026-04-24")
p.add_argument("--nom", default="principal")
args = p.parse_args()
if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", args.nom) or args.nom == "demo_p5":
    p.error("Nom invalide ou réservé aux données fictives P5")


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

# Elasticsearch : uniquement les index de l'exécution sélectionnée.
es = client_elastic()
suffixe = "" if args.nom == "principal" else "_" + args.nom
noms = ["indicateurs_15min", "indicateur_mandat", "erreur_modele", "latence", "progression"]
indices = {nom: nom + suffixe for nom in noms}
for index in indices.values():
    if not es.indices.exists(index=index):
        raise RuntimeError(f"Index absent : {index}")
es.indices.refresh(index=",".join(indices.values()))
controle["execution"] = args.nom
controle["elasticsearch"] = {i: es.count(index=i)["count"] for i in indices.values()}


def documents(nom, query=None):
    for hit in helpers.scan(es, index=indices[nom], query={"query": query or {"match_all": {}}}):
        yield hit["_source"]


# Même borne temporelle locale que Spark (America/Toronto).
depuis = datetime.strptime(args.depuis, "%Y-%m-%d").replace(tzinfo=ZoneInfo("America/Toronto"))
somme_flux = sum(d["nb_courses"] for d in documents("indicateurs_15min", {"range": {"debut": {"gte": depuis.isoformat()}}}))
periode = nettoyee.filter(F.col("fin") >= F.to_timestamp(F.lit(depuis.isoformat())))
compte_lots = periode.count()
compte_distinct = periode.select("course_id").distinct().count()
controle["coherence_depuis_" + args.depuis] = {
    "somme_nb_courses_elasticsearch": somme_flux,
    "courses_zone_nettoyee": compte_lots,
    "courses_distinctes_zone_nettoyee": compte_distinct,
    "doublons_zone_nettoyee": compte_lots - compte_distinct,
    "ecart": compte_lots - somme_flux}

# Latence et watermark : les médianes de quantiles ne sont pas des quantiles globaux.
latences = list(documents("latence"))
if latences:
    med = [d["mediane_ms"] for d in latences if d.get("mediane_ms") is not None]
    p95 = [d["p95_ms"] for d in latences if d.get("p95_ms") is not None]
    controle["latence_ms"] = {"micro_lots": len(latences),
                              "mediane_des_medianes": median(med) if med else None,
                              "mediane_des_p95": median(p95) if p95 else None}
groupes = {}
for d in documents("progression"):
    cle = (d["requete"], d["watermark"])
    g = groupes.setdefault(cle, {"rejets": 0, "lots": set()})
    g["rejets"] += d["rejetees_par_watermark_dernier_lot"]
    g["lots"].add(d["id_lot"])
controle["rejetees_par_watermark"] = [
    {"index": indices["progression"], "requete": q, "watermark": w,
     "rejetees_observees": g["rejets"], "micro_lots_observes": len(g["lots"]),
     "lots_manquants_dans_intervalle": max(g["lots"]) - min(g["lots"]) + 1 - len(g["lots"])}
    for (q, w), g in sorted(groupes.items())]

print(json.dumps(controle, indent=2, ensure_ascii=False, default=str))
with open(f"{RESULTATS}/controle{suffixe}.json", "w", encoding="utf-8") as f:
    json.dump(controle, f, indent=2, ensure_ascii=False, default=str)
print(f"Contrôle écrit dans resultats/controle{suffixe}.json")
