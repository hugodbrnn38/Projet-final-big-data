"""INF6303 - Projet de session - Étape 5 : entraîner le modèle MLlib  [À COMPLÉTER : TODO 5]

La cible à prédire dépend du mandat du groupe (MANDAT dans commun.py) :
  duree (min), total ($), vitesse (km/h), tarif_km ($/km)  -> régression
  longue (> 30 min), lente (< 15 km/h)                       -> classification
On prédit à partir de ce qui est connu à la prise en charge (voir commun.caracteristiques).

  - Données : la zone nettoyée de HDFS (historique d'avril 2026, avant le 24 avril).
  - Séparation TEMPORELLE : entraînement du 1er au 16 avril, test du 17 au 23 avril.
  - Référence naïve [FOURNIE] : moyenne (régression) ou classe majoritaire (classification).
  - Modèle 1 [FOURNI] : régression linéaire ou régression logistique.
  - Autre(s) modèle(s) [TODO 5].
  - Le meilleur modèle selon la métrique principale est enregistré dans HDFS ; l'étape 3
    l'applique ensuite au flux (TODO 3).
Résultats : resultats/modele.json

Lancement (dans le conteneur spark) :  spark-submit --driver-memory 3g 05_entrainement_modele.py
"""
import json

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator, RegressionEvaluator)
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (MANDAT, MODELE, RESULTATS, caracteristiques, cible_du_mandat,
                    lire_nettoyee)

spark = SparkSession.builder.appName("05-modele").getOrCreate()
CIBLE, TYPE = cible_du_mandat()
print(f"Mandat {MANDAT} : cible « {CIBLE} » ({TYPE})")

donnees = (caracteristiques(lire_nettoyee(spark).dropDuplicates(["course_id"]))
           .filter(F.col("fin") < "2026-04-24")
           .filter((F.col("duree_min") > 0) & (F.col("duree_min") <= 180))
           .filter(F.col("cible").isNotNull() & ~F.isnan("cible")))

entrainement = donnees.filter(F.col("fin") < "2026-04-17")
test = donnees.filter(F.col("fin") >= "2026-04-17")
entrainement.cache()
print(f"Entraînement : {entrainement.count():,} courses ; test : {test.count():,} courses"
      .replace(",", " "))

# Préparation commune : zones encodées en « one-hot », puis vecteur de caractéristiques
encodeur = OneHotEncoder(inputCols=["zone_depart", "zone_arrivee"],
                         outputCols=["zone_depart_oh", "zone_arrivee_oh"],
                         handleInvalid="keep")
assembleur = VectorAssembler(
    inputCols=["distance_km", "heure", "jour_semaine", "passagers_c",
               "zone_depart_oh", "zone_arrivee_oh"],
    outputCol="features", handleInvalid="skip")

if TYPE == "regression":
    METRIQUE, PLUS_PETIT_EST_MIEUX = "mae", True
    ev = {m: RegressionEvaluator(labelCol="cible", predictionCol="prediction", metricName=m)
          for m in ("mae", "rmse", "r2")}
else:
    METRIQUE, PLUS_PETIT_EST_MIEUX = "auc", False
    ev = {"auc": BinaryClassificationEvaluator(labelCol="cible", rawPredictionCol="rawPrediction",
                                               metricName="areaUnderROC"),
          "f1": MulticlassClassificationEvaluator(labelCol="cible", predictionCol="prediction",
                                                  metricName="f1"),
          "exactitude": MulticlassClassificationEvaluator(labelCol="cible",
                                                          predictionCol="prediction",
                                                          metricName="accuracy")}


def evaluer(nom, predictions, metriques=None):
    m = {"modele": nom}
    for cle in (metriques or ev):
        m[cle] = round(ev[cle].evaluate(predictions), 4)
    print(m)
    return m


resultats = {"mandat": MANDAT, "cible": CIBLE, "type": TYPE, "metrique_principale": METRIQUE,
             "periode_entrainement": "2026-04-01 au 2026-04-16",
             "periode_test": "2026-04-17 au 2026-04-23", "modeles": []}

# Référence naïve [FOURNIE]
if TYPE == "regression":
    moyenne = entrainement.agg(F.avg("cible")).first()[0]
    resultats["modeles"].append(
        evaluer("reference_moyenne", test.withColumn("prediction", F.lit(moyenne))))
    modele1 = LinearRegression(labelCol="cible", featuresCol="features", regParam=0.1)
    nom1 = "regression_lineaire"
else:
    majoritaire = float(entrainement.groupBy("cible").count().orderBy(F.desc("count")).first()[0])
    resultats["modeles"].append(evaluer("reference_classe_majoritaire",
                                        test.withColumn("prediction", F.lit(majoritaire)),
                                        ["f1", "exactitude"]))
    modele1 = LogisticRegression(labelCol="cible", featuresCol="features", regParam=0.01)
    nom1 = "regression_logistique"

# Modèle 1 [FOURNI]
pipeline1 = Pipeline(stages=[encodeur, assembleur, modele1]).fit(entrainement)
resultats["modeles"].append(evaluer(nom1, pipeline1.transform(test)))
candidats = {nom1: pipeline1}

# TODO 5 - Au moins un modèle supplémentaire, évalué selon le même protocole et
# ajouté à « resultats["modeles"] » et à « candidats » (même structure que ci-dessus).


# Enregistrer le meilleur modèle selon la métrique principale, pour l'étape 3
classement = sorted((m for m in resultats["modeles"] if m["modele"] in candidats),
                    key=lambda m: m[METRIQUE], reverse=not PLUS_PETIT_EST_MIEUX)
meilleur = classement[0]["modele"]
candidats[meilleur].write().overwrite().save(MODELE)
resultats["modele_enregistre"] = meilleur
print(f"Modèle enregistré : {meilleur} -> {MODELE}")

with open(f"{RESULTATS}/modele.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=2, ensure_ascii=False)
