"""INF6303 - Projet de session - Étape 5 : entraîner le modèle MLlib  [TODO 5 : P4, équipe 6]

La cible à prédire dépend du mandat du groupe (MANDAT dans commun.py) :
  duree (min), total ($), vitesse (km/h), tarif_km ($/km)  -> régression
  longue (> 30 min), lente (< 15 km/h)                       -> classification
On prédit à partir de ce qui est connu à la prise en charge (voir commun.caracteristiques).

  - Données : la zone nettoyée de HDFS (historique d'avril 2026, avant le 24 avril).
  - Séparation TEMPORELLE : entraînement du 1er au 16 avril, test du 17 au 23 avril.
  - Référence naïve [FOURNIE] : moyenne (régression) ou classe majoritaire (classification).
  - Modèle 1 [FOURNI] : régression linéaire ou régression logistique.
  - Modèles supplémentaires [TODO 5] : arbre de décision et forêt aléatoire.
  - Le modèle retenu maximise le F1 de la classe « lente » sur le test. Le seuil de
    chaque modèle est choisi sur l'entraînement seulement. P3 l'applique au flux
    avec commun.appliquer_modele (TODO 3).
Résultats : resultats/modele.json

Lancement (dans le conteneur spark) :  spark-submit --driver-memory 3g 05_entrainement_modele.py
"""
import json
import time
from datetime import datetime

from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (DecisionTreeClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator, RegressionEvaluator)
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (CARACTERISTIQUES, MANDAT, MODELE, RESULTATS, SCHEMA,
                    agregat_qualite_classification, appliquer_modele, caracteristiques,
                    cible_du_mandat, lire_nettoyee, predire_cible)

spark = SparkSession.builder.appName("05-modele").getOrCreate()
CIBLE, TYPE = cible_du_mandat()
print(f"Mandat {MANDAT} : cible « {CIBLE} » ({TYPE})")

# Graine fixée (numéro d'équipe) : le même code reproduit les mêmes arbres.
GRAINE = 6
# Profondeur et nombre d'arbres choisis AVANT de regarder le jeu de test.
# Une profondeur modérée laisse l'arbre croiser l'heure et la zone sans mémoriser
# chaque trajet ; le test ne sert qu'à l'évaluation finale.
PROFONDEUR_ARBRE = 8
NB_ARBRES = 40
MIN_FEUILLES_ARBRE = 80
MIN_FEUILLES_FORET = 40


def formater(nombre):
    """Affiche un entier avec des espaces comme séparateurs de milliers."""
    return f"{nombre:,}".replace(",", " ")


def etages_preparation():
    """Encodeur et assembleur : les mêmes réglages que le squelette fourni.

    Seules des variables connues à la prise en charge entrent dans le vecteur.
    Les zones sont des codes, pas des grandeurs : l'encodage one-hot évite de
    les traiter comme des nombres ordonnés. handleInvalid=keep conserve une
    catégorie pour une zone inédite ; l'assembleur écarte une distance absente.
    """
    encodeur = OneHotEncoder(inputCols=["zone_depart", "zone_arrivee"],
                             outputCols=["zone_depart_oh", "zone_arrivee_oh"],
                             handleInvalid="keep")
    assembleur = VectorAssembler(
        inputCols=["distance_km", "heure", "jour_semaine", "passagers_c",
                   "zone_depart_oh", "zone_arrivee_oh"],
        outputCol="features", handleInvalid="skip")
    return encodeur, assembleur


def verifier_variables(assembleur, encodeur):
    """Empêche une fuite : aucune variable connue seulement en fin de course."""
    interdites = {"duree_min", "tarif", "pourboire", "frais", "total", "type_paiement",
                  "vendeur", "cible", "fin", "debut", "retarde", "ts_envoi", "vitesse"}
    entrees = set(assembleur.getInputCols()) - {"zone_depart_oh", "zone_arrivee_oh"}
    if not entrees.isdisjoint(interdites) or set(encodeur.getInputCols()) != {"zone_depart", "zone_arrivee"}:
        raise SystemExit("Fuite de variables : le vecteur utilise une information "
                         "indisponible à la prise en charge.")
    if entrees | set(encodeur.getInputCols()) != set(CARACTERISTIQUES):
        raise SystemExit("Les variables du vecteur ne correspondent pas à CARACTERISTIQUES.")


def verifier_application_en_flux():
    """Contrôle, sur un mini-jeu, que le chargement et la prédiction marchent en flux.

    P3 recevra un flux Structured Streaming, pas un lot. On ajuste un tout petit
    pipeline, on le recharge, puis on le pousse dans une requête availableNow.
    """
    print("Vérification du contrat de prédiction en Structured Streaming...")
    lignes = []
    for i in range(40):
        # Trente minutes fixes : 3 km donne une course lente, 20 km une course rapide.
        debut = datetime(2026, 4, 20, 8, 0, 0)
        fin = datetime(2026, 4, 20, 8, 30, 0)
        distance = None if i % 7 == 0 else (3.0 if i % 2 == 0 else 20.0)
        lignes.append((i, 1, debut, fin, 1, distance, 1 + (i % 4), 2 + (i % 3),
                       1, 10.0, 1.0, 0.5, 11.5, False, debut))
    jeu = spark.createDataFrame(lignes, SCHEMA)
    preparation = Pipeline(stages=list(etages_preparation())).fit(caracteristiques(jeu))
    vecteurs = preparation.transform(caracteristiques(jeu))
    classificateur = LogisticRegression(labelCol="cible", featuresCol="features", maxIter=10)
    classifieur = classificateur.fit(vecteurs.filter(F.col("cible").isNotNull()))
    pipeline = PipelineModel(stages=list(preparation.stages) + [classifieur])

    # Dossier neuf : un checkpoint déjà présent refuserait la reprise.
    dossier = f"/tmp/p4_contrat_flux_{int(time.time())}"
    exemple = jeu.limit(30).cache()
    exemple.write.mode("overwrite").parquet(f"{dossier}/courses")
    flux = spark.readStream.schema(exemple.schema).parquet(f"{dossier}/courses")
    predites = appliquer_modele(flux, pipeline)
    requete = (predites.select("course_id", "prediction")
               .writeStream.format("memory").queryName("verif_flux_p4")
               .option("checkpointLocation", f"{dossier}/checkpoint")
               .trigger(availableNow=True)
               .start())
    requete.awaitTermination()
    n_predites = spark.table("verif_flux_p4").count()
    n_attendues = exemple.filter(F.col("distance_km").isNotNull()).count()
    if n_predites != n_attendues or n_predites == 0:
        raise SystemExit(f"Le flux n'a pas produit le bon nombre de prédictions "
                         f"({n_predites} au lieu de {n_attendues}).")
    print(f"Contrat de flux vérifié : {formater(n_predites)} prédictions, "
          f"les distances absentes sont écartées.")


verifier_application_en_flux()

donnees = (caracteristiques(lire_nettoyee(spark).dropDuplicates(["course_id"]))
           .filter(F.col("fin") < "2026-04-24")
           .filter((F.col("duree_min") > 0) & (F.col("duree_min") <= 180))
           .filter(F.col("cible").isNotNull() & ~F.isnan("cible")))

entrainement = donnees.filter(F.col("fin") < "2026-04-17")
test = donnees.filter(F.col("fin") >= "2026-04-17")
donnees.persist(StorageLevel.MEMORY_AND_DISK)
print(f"Entraînement : {formater(entrainement.count())} courses ; "
      f"test : {formater(test.count())} courses")

encodeur, assembleur = etages_preparation()
verifier_variables(assembleur, encodeur)
# Une seule préparation pour tous les modèles : ils voient exactement les mêmes vecteurs.
preparation = Pipeline(stages=[encodeur, assembleur]).fit(entrainement)
jeu_entrainement = (preparation.transform(entrainement)
                    .select("course_id", "fin", "cible", "features")
                    .persist(StorageLevel.MEMORY_AND_DISK))
jeu_test = (preparation.transform(test)
            .select("course_id", "fin", "cible", "features")
            .persist(StorageLevel.MEMORY_AND_DISK))
n_entrainement = jeu_entrainement.count()
n_test = jeu_test.count()
# Échantillon brut conservé pour vérifier le rechargement, puis on libère le jeu complet.
echantillon = (test.orderBy("course_id").limit(200)
               .select(SCHEMA.fieldNames())
               .persist(StorageLevel.MEMORY_AND_DISK))
echantillon.count()
donnees.unpersist()
print(f"Après préparation : {formater(n_entrainement)} courses d'entraînement, "
      f"{formater(n_test)} de test")

# Contrôles anti-fuite sur les dates et les identifiants, avant tout ajustement.
bornes_entrainement = jeu_entrainement.agg(F.min("fin").alias("min"),
                                           F.max("fin").alias("max")).first()
bornes_test = jeu_test.agg(F.min("fin").alias("min"), F.max("fin").alias("max")).first()
if bornes_entrainement["max"] >= bornes_test["min"]:
    raise SystemExit("Fuite temporelle : une course de test n'est pas strictement "
                     "postérieure à l'entraînement.")
nb_identifiants_communs = (jeu_entrainement.select("course_id")
                           .join(jeu_test.select("course_id"), "course_id", "inner")
                           .count())
if nb_identifiants_communs != 0:
    raise SystemExit("Fuite d'identifiants : une course est à la fois en entraînement et en test.")


def part_lentes(jeu, total):
    """Part des courses réellement lentes (cible 1) dans un jeu déjà compté."""
    if total == 0:
        return 0.0
    n_lentes = jeu.filter(F.col("cible") == 1.0).count()
    return round(n_lentes / total, 4)


if TYPE == "regression":
    METRIQUE, PLUS_PETIT_EST_MIEUX = "mae", True
    ev = {m: RegressionEvaluator(labelCol="cible", predictionCol="prediction", metricName=m)
          for m in ("mae", "rmse", "r2")}
else:
    # Exactitude, précision, rappel et F1 portent sur la décision au seuil retenu.
    # Le F1 de la classe « lente » départage les modèles : l'exactitude est gonflée
    # par la classe majoritaire, et l'AUC peut couronner un modèle qui, au seuil
    # utile, ne détecte presque aucune course lente. L'AUC reste calculée.
    METRIQUE, PLUS_PETIT_EST_MIEUX = "f1_lente", False
    ev = {"auc": BinaryClassificationEvaluator(labelCol="cible", rawPredictionCol="rawPrediction",
                                               metricName="areaUnderROC"),
          "f1": MulticlassClassificationEvaluator(labelCol="cible", predictionCol="prediction",
                                                  metricName="f1"),
          "exactitude": MulticlassClassificationEvaluator(labelCol="cible",
                                                          predictionCol="prediction",
                                                          metricName="accuracy"),
          "precision_lente": MulticlassClassificationEvaluator(
              labelCol="cible", predictionCol="prediction",
              metricName="precisionByLabel", metricLabel=1.0),
          "rappel_lente": MulticlassClassificationEvaluator(
              labelCol="cible", predictionCol="prediction",
              metricName="recallByLabel", metricLabel=1.0),
          "f1_lente": MulticlassClassificationEvaluator(
              labelCol="cible", predictionCol="prediction",
              metricName="fMeasureByLabel", metricLabel=1.0)}

METRIQUES_SANS_SCORE = ["f1", "exactitude", "precision_lente", "rappel_lente", "f1_lente"]


def evaluer(nom, predictions, metriques=None):
    """Calcule les métriques demandées et la matrice de confusion, sur des données mises en cache."""
    predictions = predictions.persist(StorageLevel.MEMORY_AND_DISK)
    predictions.count()
    m = {"modele": nom}
    try:
        for cle in (metriques or ev):
            m[cle] = round(float(ev[cle].evaluate(predictions)), 4)
        matrice = predictions.groupBy("cible", "prediction").count().collect()
        m["matrice_confusion"] = [
            {"cible": float(ligne["cible"]), "prediction": float(ligne["prediction"]),
             "nb": int(ligne["count"])}
            for ligne in matrice]
    finally:
        predictions.unpersist()
    print(m)
    return m


def pipeline_complet(classifieur):
    """Recompose le pipeline enregistrable : préparation ajustée, puis classifieur ajusté."""
    return PipelineModel(stages=list(preparation.stages) + [classifieur])


def meilleur_seuil(modele, jeu):
    """Seuil de probabilité qui maximise le F1 de la classe lente, sur ce jeu seulement.

    Le jeu doit être l'entraînement : le test ne sert pas à régler le seuil.
    Les probabilités sont regroupées par centième, puis chaque seuil est essayé
    sans relire les courses.
    """
    from pyspark.ml.functions import vector_to_array
    lignes = (modele.transform(jeu)
              .select(F.col("cible").alias("y"),
                      F.floor(vector_to_array("probability")[1] * 100).cast("int").alias("bin"))
              .groupBy("bin")
              .agg(F.count("*").alias("n"), F.sum("y").alias("positifs"))
              .collect())
    comptes = {int(ligne["bin"]): (int(ligne["n"]), float(ligne["positifs"])) for ligne in lignes}
    total_positifs = sum(positifs for _, positifs in comptes.values())
    meilleur_f1, meilleur_k = -1.0, 50
    vrais_positifs, faux_positifs = 0.0, 0.0
    for k in range(100, -1, -1):
        n, positifs = comptes.get(k, (0, 0.0))
        vrais_positifs += positifs
        faux_positifs += n - positifs
        annonces = vrais_positifs + faux_positifs
        if annonces == 0 or total_positifs == 0:
            continue
        precision = vrais_positifs / annonces
        rappel = vrais_positifs / total_positifs
        if precision + rappel == 0:
            continue
        f1 = 2 * precision * rappel / (precision + rappel)
        if f1 > meilleur_f1:
            meilleur_f1, meilleur_k = f1, k
    if meilleur_f1 < 0:
        return 0.5, 0.0
    return meilleur_k / 100.0, round(meilleur_f1, 4)


def fixer_seuil(modele, seuil):
    """1 est prédit lorsque la probabilité de la classe lente dépasse ce seuil.

    La régression logistique expose setThreshold. L'arbre et la forêt exposent
    setThresholds : le rapport des deux seuils reproduit la même règle.
    """
    seuil = float(seuil)
    java = modele._java_obj
    try:
        java.setThreshold(seuil)
    except Exception:
        passerelle = spark.sparkContext._gateway
        tableau = passerelle.new_array(passerelle.jvm.double, 2)
        tableau[0] = 1.0 - seuil
        tableau[1] = seuil
        java.setThresholds(tableau)
    return modele


resultats = {"mandat": MANDAT, "equipe": 6, "cible": CIBLE, "type": TYPE,
             "metrique_principale": METRIQUE,
             "periode_entrainement": "2026-04-01 au 2026-04-16",
             "periode_test": "2026-04-17 au 2026-04-23",
             "variables": list(CARACTERISTIQUES),
             "variables_exclues": ["duree_min", "tarif", "pourboire", "frais", "total",
                                   "type_paiement", "vendeur", "vitesse"],
             "donnees": {},
             "modeles": [],
             "hyperparametres": {}}

# Référence naïve [FOURNIE], évaluée sur exactement les mêmes courses que les modèles.
if TYPE == "regression":
    moyenne = entrainement.agg(F.avg("cible")).first()[0]
    resultats["modeles"].append(
        evaluer("reference_moyenne", test.withColumn("prediction", F.lit(moyenne))))
    nom1 = "regression_lineaire"
    classifieur1 = LinearRegression(labelCol="cible", featuresCol="features", regParam=0.1)
    params1 = {"regParam": 0.1}
else:
    majoritaire = float(jeu_entrainement.groupBy("cible").count()
                        .orderBy(F.desc("count")).first()["cible"])
    resultats["reference"] = {"regle": "classe_majoritaire", "classe": majoritaire}
    resultats["modeles"].append(
        evaluer("reference_classe_majoritaire",
                jeu_test.withColumn("prediction", F.lit(majoritaire)),
                METRIQUES_SANS_SCORE))
    nom1 = "regression_logistique"
    classifieur1 = LogisticRegression(labelCol="cible", featuresCol="features", regParam=0.01,
                                      maxIter=100)
    params1 = {"regParam": 0.01, "maxIter": 100, "seuil": 0.5}

candidats = {}


def ajuster(nom, estimateur, hyperparametres):
    """Ajuste un modèle sur l'entraînement, règle son seuil là, puis l'évalue une fois sur le test."""
    print(f"Ajustement : {nom}")
    modele = estimateur.fit(jeu_entrainement)
    if TYPE == "classification":
        seuil, f1_apprentissage = meilleur_seuil(modele, jeu_entrainement)
        fixer_seuil(modele, seuil)
        hyperparametres = dict(hyperparametres)
        hyperparametres["seuil"] = round(seuil, 2)
        hyperparametres["f1_lente_apprentissage"] = f1_apprentissage
        print(f"  seuil d'entraînement : {seuil:.2f} "
              f"(F1 lente sur l'entraînement : {f1_apprentissage})")
    resultats["modeles"].append(evaluer(nom, modele.transform(jeu_test)))
    resultats["hyperparametres"][nom] = hyperparametres
    candidats[nom] = pipeline_complet(modele)
    return modele


# Modèle 1 [FOURNI] : régression linéaire ou logistique, régularisation du squelette.
ajuster(nom1, classifieur1, params1)

# TODO 5 - Deux modèles non linéaires. L'heure de pointe et la zone interagissent
# (constat de P2) : un arbre peut représenter ces croisements, une forêt en réduit la variance.
# Les hyperparamètres sont fixés avant l'évaluation sur le test : le test ne sert pas au réglage.
if TYPE == "classification":
    ajuster("arbre_decision",
            DecisionTreeClassifier(labelCol="cible", featuresCol="features",
                                   maxDepth=PROFONDEUR_ARBRE,
                                   minInstancesPerNode=MIN_FEUILLES_ARBRE,
                                   seed=GRAINE),
            {"maxDepth": PROFONDEUR_ARBRE, "minInstancesPerNode": MIN_FEUILLES_ARBRE,
             "seed": GRAINE})
    ajuster("foret_aleatoire",
            RandomForestClassifier(labelCol="cible", featuresCol="features",
                                   numTrees=NB_ARBRES, maxDepth=PROFONDEUR_ARBRE,
                                   minInstancesPerNode=MIN_FEUILLES_FORET,
                                   featureSubsetStrategy="sqrt", subsamplingRate=0.8,
                                   seed=GRAINE),
            {"numTrees": NB_ARBRES, "maxDepth": PROFONDEUR_ARBRE,
             "minInstancesPerNode": MIN_FEUILLES_FORET, "featureSubsetStrategy": "sqrt",
             "subsamplingRate": 0.8, "seed": GRAINE})

# Enregistrer le meilleur modèle selon la métrique principale, pour l'étape 3.
classement = sorted((m for m in resultats["modeles"] if m["modele"] in candidats),
                    key=lambda m: m[METRIQUE], reverse=not PLUS_PETIT_EST_MIEUX)
meilleur = classement[0]["modele"]
candidats[meilleur].write().overwrite().save(MODELE)
resultats["modele_enregistre"] = meilleur
resultats["classement_metrique_principale"] = [m["modele"] for m in classement]
resultats["justification_choix"] = (
    "Le modèle retenu est celui dont le F1 de la classe lente est le plus élevé "
    "sur la période de test. Le seuil de chaque modèle a été fixé sur l'entraînement "
    "seulement. L'exactitude, la précision, le rappel et l'AUC sont rapportés ; "
    "l'AUC ne départage pas, parce qu'elle ne dit pas si le seuil détecte les courses lentes."
)
print(f"Modèle enregistré : {meilleur} -> {MODELE}")

# Le fichier rechargé doit prédire comme le pipeline encore en mémoire.
print("Vérification du rechargement et d'un micro-lot en flux...")
recharge = PipelineModel.load(MODELE)
en_memoire = (candidats[meilleur].transform(caracteristiques(echantillon))
              .select("course_id", F.col("prediction").alias("prediction_memoire")))
depuis_disque = (appliquer_modele(echantillon, recharge)
                 .select("course_id", F.col("prediction").alias("prediction_disque")))
ecarts = (en_memoire.join(depuis_disque, "course_id")
          .filter(F.col("prediction_memoire") != F.col("prediction_disque"))
          .count())
if ecarts != 0:
    raise SystemExit("Le modèle rechargé ne reproduit pas les prédictions du modèle en mémoire.")

dossier_flux = f"/tmp/p4_rejeu_modele_{int(time.time())}"
echantillon.write.mode("overwrite").parquet(f"{dossier_flux}/courses")
flux = spark.readStream.schema(echantillon.schema).parquet(f"{dossier_flux}/courses")
predictions_flux = predire_cible(flux, recharge)
requete_flux = (predictions_flux.select("prediction")
                .writeStream.format("memory").queryName("verif_modele_flux")
                .option("checkpointLocation", f"{dossier_flux}/checkpoint")
                .trigger(availableNow=True)
                .start())
requete_flux.awaitTermination()
n_flux = spark.table("verif_modele_flux").count()
if n_flux != echantillon.count():
    raise SystemExit(f"Le modèle rechargé n'a pas préduit tout l'échantillon en flux ({n_flux}).")

# Même contrat que la requête « erreur_modele » de P3 : agrégat en mode update.
fenetres = {}


def conserver_fenetre(lot, id_lot):
    """Garde la dernière mise à jour de chaque fenêtre (mode update)."""
    for ligne in lot.collect():
        fenetres[str(ligne["debut"])] = ligne.asDict(recursive=True)


flux_agregat = spark.readStream.schema(echantillon.schema).parquet(f"{dossier_flux}/courses")
agregat = agregat_qualite_classification(flux_agregat, recharge, "20 minutes")
requete_agregat = (agregat.writeStream.foreachBatch(conserver_fenetre)
                   .outputMode("update")
                   .option("checkpointLocation", f"{dossier_flux}/checkpoint_agregat")
                   .trigger(availableNow=True)
                   .start())
requete_agregat.awaitTermination()
total_fenetres = sum(int(ligne["nb_courses"]) for ligne in fenetres.values())
colonnes_agregat = set(next(iter(fenetres.values()), {}))
colonnes_attendues = {"debut", "nb_courses", "cible_reelle_moy", "prediction_moy", "exactitude"}
if total_fenetres != n_flux or not colonnes_attendues <= colonnes_agregat:
    raise SystemExit("L'agrégat de qualité en flux ne reproduit pas l'échantillon "
                     f"({total_fenetres} courses, colonnes {sorted(colonnes_agregat)}).")
print(f"Agrégat de flux vérifié : {len(fenetres)} fenêtres, {formater(total_fenetres)} courses.")

resultats["donnees"] = {
    "nb_entrainement": n_entrainement,
    "nb_test": n_test,
    "part_lentes_entrainement": part_lentes(jeu_entrainement, n_entrainement),
    "part_lentes_test": part_lentes(jeu_test, n_test),
    "fin_min_entrainement": str(bornes_entrainement["min"]),
    "fin_max_entrainement": str(bornes_entrainement["max"]),
    "fin_min_test": str(bornes_test["min"]),
    "fin_max_test": str(bornes_test["max"]),
    "course_id_en_commun": nb_identifiants_communs,
}
resultats["controles"] = {
    "decoupage_chronologique": True,
    "aucun_identifiant_partage": True,
    "variables_prise_en_charge_seulement": True,
    "rechargement_identique": True,
    "prediction_flux_structured_streaming": True,
    "agregat_qualite_en_flux": True,
    "nb_predictions_flux": n_flux,
    "nb_courses_agregat_flux": total_fenetres,
}
resultats["integration_p3"] = {
    "chargement": "from commun import charger_modele\nmodele = charger_modele()",
    "prediction_lot_ou_flux": "from commun import appliquer_modele\npredictions = appliquer_modele(courses_nettoyees, modele)",
    "requete_erreur_modele": (
        "from commun import agregat_qualite_classification\n"
        "return agregat_qualite_classification(courses, modele, args.watermark)"
    ),
    "chemin_hdfs": MODELE,
    "colonnes_prediction": ["fin", "cible", "prediction"],
    "colonnes_agregat": ["debut", "nb_courses", "cible_reelle_moy", "prediction_moy", "exactitude"],
    "prediction_positive": "1.0 = course lente (vitesse réelle < 15 km/h)",
}

with open(f"{RESULTATS}/modele.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=2, ensure_ascii=False)
print(f"Résultats écrits dans {RESULTATS}/modele.json")

jeu_entrainement.unpersist()
jeu_test.unpersist()
echantillon.unpersist()
spark.stop()
