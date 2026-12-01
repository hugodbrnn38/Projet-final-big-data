"""INF6303 - Projet de session - Étape 3 : indicateurs en continu  [À COMPLÉTER : TODO 3]

Lit le topic « courses », nettoie les courses (TODO 1), calcule des indicateurs sur
des fenêtres de 15 minutes en TEMPS DE L'ÉVÉNEMENT (heure de fin de course), et les
publie dans MongoDB (base « projet »), où le tableau de bord les lit.

Requêtes en continu :
  A. indicateurs_15min : courses, revenu, distance et durée par fenêtre    [FOURNI]
  B. indicateur_mandat : qualité de service par secteur de départ (M6)
  C. erreur_modele     : qualité du modèle MLlib appliqué au flux           [TODO 3, après l'étape 05]
  D. latence           : latence de bout en bout, par micro-lot             [FOURNI]
Toutes les 30 secondes, le programme enregistre aussi dans la collection
« progression » le nombre de lignes rejetées par le watermark.

Lancement (dans le conteneur spark), AVANT de lancer le producteur en mode demo :
  spark-submit 03_flux_indicateurs.py                         # requêtes A, B, D
  spark-submit 03_flux_indicateurs.py --modele                # ajoute C (modèle entraîné requis)
  spark-submit 03_flux_indicateurs.py --watermark "5 minutes" --nom essai_wm5
Options :
  --depart    latest (défaut : seulement les nouveaux messages) ou earliest (tout le topic)
  --watermark durée du watermark (défaut : 20 minutes)
  --nom       nom de l'exécution (défaut : principal). Un autre nom repart de zéro avec
              ses propres checkpoints et des collections suffixées (_<nom>),
              sans toucher à celles du tableau de bord.
Interface Spark : http://localhost:4041 (si 02 tourne déjà sur 4040)
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (CHECKPOINTS, MODELE, ajouter_document, analyser, caracteristiques,
                    ecrire_mongo, lire_kafka, lire_zones, nettoyer)

p = argparse.ArgumentParser()
p.add_argument("--depart", default="latest", choices=["latest", "earliest"])
p.add_argument("--watermark", default="20 minutes")
p.add_argument("--modele", action="store_true")
p.add_argument("--nom", default="principal")
args = p.parse_args()

spark = SparkSession.builder.appName("03-indicateurs").getOrCreate()
FENETRE = "15 minutes"
brut = lire_kafka(spark, depart=args.depart, max_par_lot=50000)
courses = nettoyer(analyser(brut))


def nom_collection(collection):
    """Collections du tableau de bord pour l'exécution « principal » ; sinon suffixées
    (par exemple indicateurs_15min_essai_wm5), pour comparer deux exécutions."""
    return collection if args.nom == "principal" else f"{collection}_{args.nom}"


def lancer(df, nom, collection, cle):
    """Démarre une requête en continu qui écrit dans MongoDB, avec son checkpoint."""
    return (df.writeStream
            .queryName(nom)
            .outputMode("update")
            .foreachBatch(ecrire_mongo(nom_collection(collection), cle))
            .option("checkpointLocation", f"{CHECKPOINTS}/{args.nom}_{nom}")
            .trigger(processingTime="5 seconds")
            .start())


# ---------------------------------------------------------------------------
# A. Indicateurs de la ville par fenêtre de 15 minutes  [FOURNI]
# ---------------------------------------------------------------------------
indicateurs = (courses
    .withWatermark("fin", args.watermark)
    .groupBy(F.window("fin", FENETRE).alias("f"))
    .agg(F.count("*").alias("nb_courses"),
         F.round(F.sum("total"), 2).alias("revenu_total"),
         F.round(F.avg("distance_km"), 2).alias("distance_moy_km"),
         F.round(F.avg((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60), 1)
          .alias("duree_moy_min"))
    .select(F.col("f.start").alias("debut"), F.col("f.end").alias("fin_fenetre"),
            "nb_courses", "revenu_total", "distance_moy_km", "duree_moy_min"))
lancer(indicateurs, "indicateurs", "indicateurs_15min", ["debut"])


# ---------------------------------------------------------------------------
# B. M6 - Qualité de service par secteur de départ
# ---------------------------------------------------------------------------
def indicateur_du_mandat(courses, zones):
    """Mesure la durée, la vitesse et la part des courses lentes par secteur."""
    secteurs = zones.select(F.col("zone_id").alias("zone_depart"), "secteur")
    duree_secondes = F.unix_timestamp("fin") - F.unix_timestamp("debut")
    distance = F.col("distance_km")
    duree_valide = duree_secondes > 0
    vitesse_valide = duree_valide & (distance >= 0) & (distance < float("inf"))

    return (courses
            .join(F.broadcast(secteurs), on="zone_depart", how="left")
            .withColumn("secteur", F.coalesce(F.col("secteur"), F.lit("Inconnu")))
            .withColumn("duree_min", F.when(duree_valide, duree_secondes / 60.0))
            .withColumn("vitesse_kmh", F.when(vitesse_valide, distance * 3600.0 / duree_secondes))
            .withWatermark("fin", args.watermark)
            .groupBy(F.window("fin", FENETRE).alias("fenetre"), "secteur")
            .agg(F.count("*").alias("nb_courses"),
                 F.count("vitesse_kmh").alias("nb_vitesses_valides"),
                 F.count(F.when(F.col("vitesse_kmh") < 15, 1)).alias("nb_courses_lentes"),
                 F.round(F.avg("duree_min"), 2).alias("duree_moy_min"),
                 F.round(F.avg("vitesse_kmh"), 2).alias("vitesse_moy_kmh"))
            .withColumn("pct_courses_lentes", F.when(
                F.col("nb_vitesses_valides") > 0,
                F.round(100.0 * F.col("nb_courses_lentes") / F.col("nb_vitesses_valides"), 2)))
            .select(F.col("fenetre.start").alias("debut"),
                    F.col("fenetre.end").alias("fin_fenetre"),
                    "secteur", "nb_courses", "nb_vitesses_valides", "nb_courses_lentes",
                    "duree_moy_min", "vitesse_moy_kmh", "pct_courses_lentes"))


indicateur = indicateur_du_mandat(courses, lire_zones(spark))
lancer(indicateur, "indicateur_mandat", "indicateur_mandat", ["debut", "secteur"])


# ---------------------------------------------------------------------------
# C. TODO 3 - Appliquer le modèle MLlib au flux
# ---------------------------------------------------------------------------
def erreur_du_modele(courses, modele):
    """À COMPLÉTER par P3 (TODO 3).

    P4 fournit déjà le modèle et la procédure. Branchement prévu, sans changer
    le watermark ni les checkpoints de cette requête :

        from commun import agregat_qualite_classification
        return agregat_qualite_classification(courses, modele, args.watermark)

    agregat_qualite_classification applique le PipelineModel (mêmes variables
    qu'à l'entraînement) et retourne debut, nb_courses, cible_reelle_moy,
    prediction_moy et exactitude. « courses » ne doit pas déjà avoir de watermark.
    Retournez None tant que P3 n'a pas branché cet appel.
    """
    return None   # TODO 3


if args.modele:
    from pyspark.ml import PipelineModel
    erreur = erreur_du_modele(courses, PipelineModel.load(MODELE))
    if erreur is not None:
        lancer(erreur, "erreur_modele", "erreur_modele", ["debut"])
    else:
        print("TODO 3 non fait : la requête « erreur_modele » n'est pas lancée.")


# ---------------------------------------------------------------------------
# D. Latence de bout en bout, par micro-lot  [FOURNI]
#    latence = heure d'écriture par Spark - heure de publication par le producteur
# ---------------------------------------------------------------------------
def mesurer_latence(lot, id_lot):
    mesures = (lot.select(((F.unix_millis(F.current_timestamp()) - F.unix_millis("ts_envoi")))
                          .alias("ms"), "retarde"))
    nb = mesures.count()
    if nb == 0:
        return
    q50, q95 = mesures.approxQuantile("ms", [0.5, 0.95], 0.01)
    retardes = mesures.filter("retarde").count()
    ajouter_document(nom_collection("latence"), {"ts": datetime.now(timezone.utc), "id_lot": id_lot,
                                 "nb_messages": nb, "retardes_injectes": retardes,
                                 "mediane_ms": q50, "p95_ms": q95})


(analyser(brut).writeStream
    .queryName("latence")
    .foreachBatch(mesurer_latence)
    .option("checkpointLocation", f"{CHECKPOINTS}/{args.nom}_latence")
    .trigger(processingTime="5 seconds")
    .start())

# ---------------------------------------------------------------------------
# Suivi : lignes rejetées par le watermark  [FOURNI]
# ---------------------------------------------------------------------------
print(f"Indicateurs en cours (watermark : {args.watermark}). Arrêt : Ctrl+C")
while True:
    # Attend 30 s ; lève l'erreur si une requête s'est arrêtée sur une exception
    if spark.streams.awaitAnyTermination(30):
        break
    for q in spark.streams.active:
        prog = q.lastProgress
        if not prog or not prog.get("stateOperators"):
            continue
        rejetees = sum(op.get("numRowsDroppedByWatermark", 0) for op in prog["stateOperators"])
        etat = sum(op.get("numRowsTotal", 0) for op in prog["stateOperators"])
        ajouter_document(nom_collection("progression"), {
            "ts": datetime.now(timezone.utc), "requete": q.name, "watermark": args.watermark,
            "rejetees_par_watermark_dernier_lot": rejetees, "lignes_en_etat": etat,
            "lignes_par_seconde": prog.get("processedRowsPerSecond")})
        print(f"  [{q.name}] rejetées par le watermark (dernier lot) : {rejetees} ; "
              f"lignes en mémoire d'état : {etat}")
