"""INF6303 - Projet de session - Étape 4 : analyses en lots sur l'historique  [À COMPLÉTER : TODO 4]

Programme EN LOTS (pas en continu) qui relit les zones de HDFS archivées par l'étape 2.
  1. Exploration de la qualité de la zone brute                     [TODO 4]
  2. Contrôle de la zone nettoyée (volume, doublons, période)       [FOURNI]
  3. Requêtes Spark SQL sur l'historique : une fournie, deux à écrire [TODO 4]
  4. Plan d'exécution (explain) de la requête fournie               [FOURNI]
Résultats : resultats/analyse_lots.json et resultats/plan_requete.txt

Lancement (dans le conteneur spark) :  spark-submit 04_analyse_lots.py
"""
import contextlib
import io
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import RESULTATS, SCHEMA, lire_brute, lire_nettoyee, lire_zones

spark = SparkSession.builder.appName("04-analyse-lots").getOrCreate()
resultats = {}

# ---------------------------------------------------------------------------
# 1. TODO 4 - Exploration de la qualité des données de la zone brute
#    Repérez et quantifiez les anomalies ; vos constats fondent les règles du TODO 1.
#    Ajoutez vos résultats au dictionnaire, par exemple resultats["qualite"] = {...}
# ---------------------------------------------------------------------------
brute = (lire_brute(spark)
         .select(F.from_json("json", SCHEMA).alias("c")).select("c.*"))
resultats["zone_brute_messages"] = brute.count()


# ---------------------------------------------------------------------------
# 2. Contrôle de la zone nettoyée  [FOURNI]
# ---------------------------------------------------------------------------
nettoyee = lire_nettoyee(spark)
n = nettoyee.count()
n_uniques = nettoyee.select("course_id").distinct().count()
periode = nettoyee.agg(F.min("fin").alias("min"), F.max("fin").alias("max")).first()
resultats["zone_nettoyee"] = {"courses": n, "course_id_distincts": n_uniques,
                              "doublons": n - n_uniques,
                              "premiere_fin": str(periode["min"]),
                              "derniere_fin": str(periode["max"])}
print("Zone nettoyée :", resultats["zone_nettoyee"])

# Une course publiée deux fois (producteur relancé) ne doit compter qu'une fois
nettoyee = nettoyee.dropDuplicates(["course_id"])
nettoyee.createOrReplaceTempView("courses")
lire_zones(spark).createOrReplaceTempView("zones")

# ---------------------------------------------------------------------------
# 3. Requêtes Spark SQL
# ---------------------------------------------------------------------------
# Requête 1 [FOURNIE] : les 10 zones de départ qui rapportent le plus
requete1 = spark.sql("""
    SELECT z.secteur, z.zone,
           COUNT(*)                  AS nb_courses,
           ROUND(SUM(c.total), 0)    AS revenu_total,
           ROUND(AVG(c.pourboire),2) AS pourboire_moy
    FROM courses c JOIN zones z ON c.zone_depart = z.zone_id
    GROUP BY z.secteur, z.zone
    ORDER BY revenu_total DESC
    LIMIT 10
""")
requete1.show(truncate=False)
resultats["requete1_top10_zones"] = [r.asDict() for r in requete1.collect()]

# TODO 4 - Requêtes 2 et 3 : deux questions d'affaires de votre choix, justifiées
# dans le rapport. Enregistrez leurs résultats dans resultats["requete2"] et ["requete3"].


# ---------------------------------------------------------------------------
# 4. Plan d'exécution de la requête 1  [FOURNI]
# ---------------------------------------------------------------------------
tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    requete1.explain("formatted")
with open(f"{RESULTATS}/plan_requete.txt", "w", encoding="utf-8") as f:
    f.write(tampon.getvalue())

with open(f"{RESULTATS}/analyse_lots.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=2, ensure_ascii=False, default=str)
print("Résultats écrits dans resultats/analyse_lots.json et resultats/plan_requete.txt")
