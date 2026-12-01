"""INF6303 - Projet de session - Étape 4 : analyses en lots sur l'historique  [TODO 4 : P2]

Programme EN LOTS (pas en continu) qui relit les zones de HDFS archivées par l'étape 2.
  1. Exploration de la qualité de la zone brute                     [TODO 4]
  2. Contrôle de la zone nettoyée (volume, doublons, période)       [FOURNI]
     + bilan des volumes brute / nettoyée                           [TODO 4]
  3. Requêtes Spark SQL sur l'historique : une fournie, deux à écrire [TODO 4]
  4. Plan d'exécution (explain) de la requête fournie               [FOURNI]
     + plan de la requête 3                                         [TODO 4]
Résultats : resultats/analyse_lots.json, resultats/plan_requete.txt et
            resultats/plan_requete3.txt

Lancement (dans le conteneur spark) :  spark-submit 04_analyse_lots.py
"""
import contextlib
import io
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (RESULTATS, SCHEMA, anomalies, lire_brute, lire_nettoyee, lire_zones,
                    nettoyer)

spark = SparkSession.builder.appName("04-analyse-lots").getOrCreate()
resultats = {}

# ---------------------------------------------------------------------------
# 1. TODO 4 - Exploration de la qualité des données de la zone brute
#    Repérez et quantifiez les anomalies ; vos constats fondent les règles du TODO 1.
#    Ajoutez vos résultats au dictionnaire, par exemple resultats["qualite"] = {...}
# ---------------------------------------------------------------------------
brute = (lire_brute(spark)
         .select(F.from_json("json", SCHEMA).alias("c"), "partition", "offset")
         .select("c.*", "partition", "offset")
         .cache())
n_brute = brute.count()
resultats["zone_brute_messages"] = n_brute


def pct(k):
    return round(100.0 * k / max(n_brute, 1), 3)


qualite = {}

# 1a. Doublons : même message archivé deux fois (même partition et offset Kafka)
#     ou même course publiée deux fois (producteur relancé : même course_id)
n_positions = brute.select("partition", "offset").distinct().count()
n_ids = brute.filter(F.col("course_id").isNotNull()).select("course_id").distinct().count()
n_lisibles = brute.filter(F.col("course_id").isNotNull()).count()
qualite["doublons"] = {"messages_kafka_en_double": n_brute - n_positions,
                       "course_id_en_double": n_lisibles - n_ids}

# 1b. Valeurs manquantes par champ (un NaN ou un infini du fichier arrive null dans Kafka)
champs = [c for c in SCHEMA.fieldNames() if c not in ("retarde", "ts_envoi")]
manquants = brute.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in champs]).first()
qualite["valeurs_manquantes"] = {c: {"nb": manquants[c], "pct": pct(manquants[c])}
                                 for c in champs if manquants[c] > 0}

# 1c. Anomalies : les MÊMES conditions que la fonction nettoyer (commun.anomalies)
regles = anomalies()
comptes = brute.agg(*[F.count(F.when(cond, 1)).alias(nom)
                      for nom, (_, cond) in regles.items()]).first()
qualite["anomalies"] = {nom: {"action": action, "nb": comptes[nom], "pct": pct(comptes[nom])}
                        for nom, (action, _) in regles.items()}

# 1d. Domaines des codes : valeurs hors des listes prévues par l'énoncé
zones_connues = [r["zone_id"] for r in lire_zones(spark).select("zone_id").collect()]
domaines = brute.agg(
    F.count(F.when(~F.col("zone_depart").isin(zones_connues), 1)).alias("zone_depart_hors_table"),
    F.count(F.when(~F.col("zone_arrivee").isin(zones_connues), 1)).alias("zone_arrivee_hors_table"),
    F.count(F.when(F.col("zone_depart").isin(48, 49), 1)).alias("zone_depart_inconnue_ou_hors_region"),
    F.count(F.when(~F.col("type_paiement").between(1, 4), 1)).alias("type_paiement_hors_1_4"),
    F.count(F.when(~F.col("vendeur").isin(1, 2), 1)).alias("vendeur_hors_1_2"),
    F.count(F.when(F.col("passagers") > 6, 1)).alias("passagers_plus_de_6"),
    F.count(F.when(F.col("tarif") == 0, 1)).alias("tarif_nul"),
    F.count(F.when((F.col("tarif") == 0) & (F.col("type_paiement") == 3), 1))
     .alias("tarif_nul_sans_frais"),
    F.count(F.when(F.col("total") < 0, 1)).alias("total_negatif"),
    # Inversion de signe : |total| = |tarif| + pourboire + frais (à 5 cents près)
    F.count(F.when((F.col("total") < 0)
                   & (F.abs(F.abs(F.col("total")) - (F.abs(F.col("tarif")) + F.col("pourboire")
                                                     + F.col("frais"))) <= 0.05), 1))
     .alias("total_negatif_inversion_de_signe_confirmee"),
    F.count(F.when(F.abs(F.abs(F.col("total")) - (F.abs(F.col("tarif")) + F.col("pourboire")
                                                  + F.col("frais"))) > 0.05, 1))
     .alias("total_incoherent_meme_en_valeur_absolue"),
).first().asDict()
qualite["domaines"] = domaines

# 1e. Distributions (quantiles) : elles fixent les seuils des règles
duree_min = (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0
mesures = brute.select(duree_min.alias("duree_min"), "distance_km",
                       (F.col("distance_km") / (duree_min / 60.0)).alias("vitesse_kmh"),
                       "tarif", "total", "passagers")
niveaux = [0.0, 0.001, 0.01, 0.5, 0.99, 0.999, 1.0]
quantiles = mesures.agg(*[F.percentile_approx(c, niveaux).alias(c) for c in mesures.columns]).first()
qualite["quantiles"] = {"niveaux": niveaux,
                        **{c: [round(v, 2) for v in quantiles[c]] for c in mesures.columns}}

# 1f. Histogrammes de la queue : où s'arrête la distribution naturelle ?
qualite["duree_par_heure_au_dela_de_1h"] = {
    int(r["heures"]): r["count"] for r in
    brute.filter(duree_min > 60).groupBy(F.floor(duree_min / 60).alias("heures")).count()
         .orderBy("heures").collect()}
qualite["distance_par_tranche_10km_au_dela_de_30km"] = {
    int(r["km"]): r["count"] for r in
    brute.filter(F.col("distance_km") > 30)
         .groupBy((F.floor(F.col("distance_km") / 10) * 10).alias("km")).count()
         .orderBy("km").limit(15).collect()}

# 1g. Effet attendu des règles appliquées EN LOTS à la zone brute
n_gardees = nettoyer(brute).count()
qualite["effet_nettoyage_sur_la_brute"] = {
    "messages": n_brute, "courses_gardees": n_gardees, "courses_rejetees": n_brute - n_gardees,
    "taux_rejet_pct": pct(n_brute - n_gardees),
    "courses_corrigees": {nom: comptes[nom] for nom, (a, _) in regles.items() if a == "correction"}}
resultats["qualite"] = qualite
print(json.dumps(qualite, indent=2, ensure_ascii=False, default=str))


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

# Bilan des volumes avant / après le rejeu de Kafka avec les règles du TODO 1.
# « ecart_avec_nettoyage_en_lots » doit valoir 0 si la zone nettoyée a bien été
# reconstruite avec les règles actuelles (sinon : rejouer Kafka, étape 5 du README).
resultats["bilan_volumes"] = {
    "zone_brute": n_brute, "zone_nettoyee": n, "rejetees": n_brute - n,
    "taux_rejet_pct": pct(n_brute - n),
    "ecart_avec_nettoyage_en_lots": n - n_gardees}
print("Bilan des volumes :", resultats["bilan_volumes"])
brute.unpersist()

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

# Vitesse et durée de chaque course ; la vitesse est null si la distance a été
# invalidée par le nettoyage (règle R5), et elle est alors exclue des moyennes.
spark.sql("""
    SELECT c.*,
           CAST((unix_timestamp(fin) - unix_timestamp(debut)) / 60.0 AS DOUBLE) AS duree_min,
           distance_km * 3600.0 / (unix_timestamp(fin) - unix_timestamp(debut)) AS vitesse_kmh,
           hour(debut)      AS heure_depart,
           dayofweek(debut) AS jour_depart
    FROM courses c
""").createOrReplaceTempView("trajets")

# Requête 2 (M6) : où et quand le service ralentit-il ?
# Vitesse, durée et part des courses lentes (< 15 km/h) par secteur de départ et
# par période : pointes du matin et du soir en semaine, reste de la semaine, fin de semaine.
requete2 = spark.sql("""
    WITH t AS (
        SELECT z.secteur, t.duree_min, t.vitesse_kmh,
               CASE WHEN t.jour_depart IN (1, 7)          THEN '4. fin de semaine'
                    WHEN t.heure_depart BETWEEN 7 AND 9   THEN '1. pointe du matin (7 h-10 h)'
                    WHEN t.heure_depart BETWEEN 15 AND 18 THEN '2. pointe du soir (15 h-19 h)'
                    ELSE '3. semaine hors pointe' END AS periode
        FROM trajets t JOIN zones z ON t.zone_depart = z.zone_id
        WHERE z.secteur NOT IN ('Inconnu', 'Hors région')
    )
    SELECT secteur, periode,
           COUNT(*)                                                AS nb_courses,
           ROUND(AVG(duree_min), 1)                                AS duree_moy_min,
           ROUND(AVG(vitesse_kmh), 1)                              AS vitesse_moy_kmh,
           ROUND(100 * AVG(CAST(vitesse_kmh < 15 AS DOUBLE)), 1)   AS pct_courses_lentes
    FROM t
    GROUP BY secteur, periode
    ORDER BY secteur, periode
""")
requete2.show(50, truncate=False)
resultats["requete2_lenteur_secteur_periode"] = [r.asDict() for r in requete2.collect()]

# Requête 3 (M6) : les traversées des ponts entre Gatineau (Québec) et Ottawa (Ontario)
# sont-elles plus lentes que les trajets dans une même province, et la pointe les
# pénalise-t-elle davantage ? Deux jointures avec la table des zones (départ et arrivée).
requete3 = spark.sql("""
    WITH t AS (
        SELECT CASE WHEN zd.secteur IN ('Hull', 'Gatineau', 'Aylmer', 'Buckingham-Masson') THEN 'QC'
                    WHEN zd.secteur LIKE 'Ottawa%' OR zd.secteur = 'Aéroport' THEN 'ON' END AS prov_dep,
               CASE WHEN za.secteur IN ('Hull', 'Gatineau', 'Aylmer', 'Buckingham-Masson') THEN 'QC'
                    WHEN za.secteur LIKE 'Ottawa%' OR za.secteur = 'Aéroport' THEN 'ON' END AS prov_arr,
               CASE WHEN t.jour_depart NOT IN (1, 7)
                         AND (t.heure_depart BETWEEN 7 AND 9 OR t.heure_depart BETWEEN 15 AND 18)
                    THEN 'pointe' ELSE 'hors pointe' END AS moment,
               t.distance_km, t.duree_min, t.vitesse_kmh
        FROM trajets t
        JOIN zones zd ON t.zone_depart  = zd.zone_id
        JOIN zones za ON t.zone_arrivee = za.zone_id
    ), typees AS (
        SELECT CASE WHEN prov_dep = prov_arr THEN concat('intra-', prov_dep)
                    ELSE concat(prov_dep, ' vers ', prov_arr) END AS trajet, *
        FROM t
        WHERE prov_dep IS NOT NULL AND prov_arr IS NOT NULL
    )
    SELECT trajet, moment,
           COUNT(*)                                                AS nb_courses,
           ROUND(AVG(distance_km), 2)                              AS distance_moy_km,
           ROUND(AVG(duree_min), 1)                                AS duree_moy_min,
           ROUND(AVG(vitesse_kmh), 1)                              AS vitesse_moy_kmh,
           ROUND(100 * AVG(CAST(vitesse_kmh < 15 AS DOUBLE)), 1)   AS pct_courses_lentes
    FROM typees
    GROUP BY trajet, moment
    ORDER BY trajet, moment
""")
requete3.show(truncate=False)
resultats["requete3_ponts_interprovinciaux"] = [r.asDict() for r in requete3.collect()]

# Plan de la requête 3 (deux jointures, deux agrégations) : à analyser dans le rapport
tampon3 = io.StringIO()
with contextlib.redirect_stdout(tampon3):
    requete3.explain("formatted")
with open(f"{RESULTATS}/plan_requete3.txt", "w", encoding="utf-8") as f:
    f.write(tampon3.getvalue())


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
