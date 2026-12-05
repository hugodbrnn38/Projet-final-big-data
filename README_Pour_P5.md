# INF6303 M6 — Contrat P3/P5 et kit de démarrage

## Installation
Copier `src/07_initialiser_elastic.py` dans `src/` du dépôt migré. Depuis sa racine :

```powershell
docker compose exec spark python3 07_initialiser_elastic.py --demo
```

Les cinq index métier sont créés sans données ; les cinq index suffixés `_demo_p5` contiennent des données entièrement fictives. Relancer le script ne duplique pas les documents. Aucun index existant n'est supprimé. Les mappings incompatibles provoquent un arrêt.

## Contrat de données

| Index | Temps | Champs et unités | Clé métier prévue |
|---|---|---|---|
| indicateurs_15min | debut, fin_fenetre | nb_courses (nombre), revenu_total ($), distance_moy_km (km), duree_moy_min (min) | debut |
| indicateur_mandat | debut, fin_fenetre | secteur, nb_courses, nb_vitesses_valides, nb_courses_lentes, duree_moy_min (min), vitesse_moy_kmh (km/h), pct_courses_lentes (0–100) | debut + secteur |
| erreur_modele | debut | nb_courses (prédites), cible_reelle_moy, prediction_moy, exactitude (fractions 0–1) | debut |
| latence | ts | id_lot, nb_messages, retardes_injectes, mediane_ms, p95_ms (ms) | id_lot dans une exécution |
| progression | ts | requete, watermark, rejetees_par_watermark_dernier_lot, lignes_en_etat, lignes_par_seconde, id_lot | requete + id_lot dans une exécution |

Les champs temporels sont de type date ; les compteurs long ; les mesures double ; secteur, requete et watermark keyword. id_lot est long. Horodatages synthétiques UTC, affichage conseillé America/Toronto. Les valeurs nulles sont possibles dans les données réelles. Une course lente a une vitesse <15 km/h ; le dénominateur est le nombre de vitesses valides.

## Kibana
Dans Stack Management > Data Views, créer cinq vues avec les noms exacts suffixés `_demo_p5`, en sélectionnant `debut` pour les trois premières et `ts` pour les deux dernières. Ne pas utiliser de wildcard qui mélange données réelles et fictives. Dans Discover, choisir une période absolue couvrant le 24 avril 2026 (heure Toronto), jusqu'au 25 avril inclus pour les mesures de fin de fenêtre.

Visualisations proposées : volume par fenêtre (sum nb_courses), revenu (sum revenu_total), qualité par secteur (100 * sum(nb_courses_lentes)/sum(nb_vitesses_valides)), exactitude pondérée (sum(exactitude*nb_courses)/sum(nb_courses), approximative car exactitude arrondie), latence p95 par micro-lot. Ne pas sommer les pourcentages ni présenter la moyenne des p95 comme un p95 global. Pour les KPI de dernière fenêtre, filtrer la fenêtre concernée. Le minimum demandé dans app.py est quatre visualisations.

## Passage de relais P3 → P5

Les TODO 2 et 3 et les écritures Elasticsearch sont intégrés et testés. Les cinq index principaux contiennent respectivement 5, 39, 5, 1 et 3 documents (ordre du contrat). Pour les données réelles, créer les cinq vues de données sans suffixe et choisir le 1er avril 2026, heure Toronto, pour consulter le test principal. Les dates de `latence` et `progression` correspondent au traitement, non à la date des courses. Le modèle P4 doit être chargé dans HDFS avant `--modele`. Les clés de progression incluent le numéro de lot. Les résultats fictifs restent séparés.

Voir `LIVRAISON_P3_M6.md` pour les commandes et preuves. La réception par P5 et la réalisation effective du tableau de bord restent à confirmer.
