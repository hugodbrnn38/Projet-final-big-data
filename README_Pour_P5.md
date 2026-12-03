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
| progression | ts | requete, watermark, rejetees_par_watermark_dernier_lot, lignes_en_etat, lignes_par_seconde, id_lot (ajout proposé) | requete + id_lot dans une exécution |

Les champs temporels sont de type date ; les compteurs long ; les mesures double ; secteur, requete et watermark keyword. id_lot est long. Horodatages synthétiques UTC, affichage conseillé America/Toronto. Les valeurs nulles sont possibles dans les données réelles. Une course lente a une vitesse <15 km/h ; le dénominateur est le nombre de vitesses valides.

## Kibana
Dans Stack Management > Data Views, créer cinq vues avec les noms exacts suffixés `_demo_p5`, en sélectionnant `debut` pour les trois premières et `ts` pour les deux dernières. Ne pas utiliser de wildcard qui mélange données réelles et fictives. Dans Discover, choisir une période absolue couvrant le 24 avril 2026 (heure Toronto), jusqu'au 25 avril inclus pour les mesures de fin de fenêtre.

Visualisations proposées : volume par fenêtre (sum nb_courses), revenu (sum revenu_total), qualité par secteur (100 * sum(nb_courses_lentes)/sum(nb_vitesses_valides)), exactitude pondérée (sum(exactitude*nb_courses)/sum(nb_courses), approximative car exactitude arrondie), latence p95 par micro-lot. Ne pas sommer les pourcentages ni présenter la moyenne des p95 comme un p95 global. Pour les KPI de dernière fenêtre, filtrer la fenêtre concernée. Le minimum demandé dans app.py est quatre visualisations.

## Audit et suite P3
- commun.py : préserver nettoyage P2 et contrat MLlib P4 ; remplacer les écritures MongoDB par Bulk API, avec identifiants déterministes et dates UTC.
- 03_flux_indicateurs.py : A et B déjà présentes ; C TODO 3 reste à brancher via agregat_qualite_classification ; D et progression à migrer. Le suivi actuel peut recompter lastProgress : prévoir une clé requête + batchId et vérifier la couverture des micro-lots.
- 06_controle_pipeline.py : remplacer comptages et agrégations MongoDB par Elasticsearch ; conserver contrôles Kafka/HDFS. Vérifier la période, les doublons et les rejets avant d'interpréter les écarts.
- app.py : référence fonctionnelle de P5, remplacée par Kibana, pas besoin de réécrire Streamlit.
- Le modèle P4 est attendu sur HDFS par le script 03 ; sa présence dans Git ne suffit pas.

## Validation attendue
96 documents chacun dans indicateurs_15min_demo_p5, erreur_modele_demo_p5 et latence_demo_p5 ; 192 dans indicateur_mandat_demo_p5 ; 288 dans progression_demo_p5 ; total 768. Les index métier sont vides lors d'une première installation. Le kit est validé syntaxiquement uniquement, pas exécuté sur le cluster utilisateur. Les limites mémoire restent à surveiller. Les résultats fictifs ne sont pas des mesures expérimentales.
