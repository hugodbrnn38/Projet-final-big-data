"""INF6303 - Projet de session - Étape 3 : indicateurs en continu  [À COMPLÉTER : TODO 2 et TODO 3]

Lit le topic « courses », nettoie les courses (TODO 1), calcule des indicateurs sur
des fenêtres de 15 minutes en TEMPS DE L'ÉVÉNEMENT (heure de fin de course), et les
publie dans MongoDB (base « projet »), où le tableau de bord les lit.

Requêtes en continu :
  A. indicateurs_15min : courses, revenu, distance et durée par fenêtre    [FOURNI]
  B. indicateur_mandat : indicateur propre au mandat du groupe (jointure) [TODO 2]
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
# B. TODO 2 - Indicateur en continu propre au mandat du groupe (voir l'énoncé)
# ---------------------------------------------------------------------------
# Colonnes qui identifient une ligne de l'indicateur (début de fenêtre + clés métier),
# par exemple ["debut", "zone_id"]. Elles forment l'identifiant _id dans MongoDB.
CLE_INDICATEUR = ["debut"]   # TODO 2


def indicateur_du_mandat(courses, zones):
    """À COMPLÉTER. Indicateur fenêtré en temps de l'événement décrit par votre mandat,
    enrichi par la table des zones (jointure flux-statique). La colonne « debut »
    (début de fenêtre) est obligatoire. Retournez None tant que ce n'est pas fait.
    """
    return None   # TODO 2


indicateur = indicateur_du_mandat(courses, lire_zones(spark))
if indicateur is not None:
    lancer(indicateur, "indicateur_mandat", "indicateur_mandat", CLE_INDICATEUR)
else:
    print("TODO 2 non fait : la requête « indicateur_mandat » n'est pas lancée.")


# ---------------------------------------------------------------------------
# C. TODO 3 - Appliquer le modèle MLlib au flux
# ---------------------------------------------------------------------------
def erreur_du_modele(courses, modele):
    """À COMPLÉTER. Le modèle entraîné à l'étape 05 prédit la cible du mandat pour
    chaque course du flux. Par fenêtre de 15 minutes, retournez au minimum :
    debut, nb_courses, cible_reelle_moy, prediction_moy, et
      - erreur_abs_moy  (mandats de régression) ;
      - exactitude      (mandats de classification).
    Retournez None tant que ce n'est pas fait.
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
