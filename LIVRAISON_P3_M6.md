# Livraison P3 — INF6303, mandat M6

Branche : `p3-streaming` — 3 décembre 2026.

## Périmètre et architecture
Kafka → Spark Structured Streaming → Elasticsearch → Kibana ; archivage parallèle Kafka → HDFS. P3 intègre l'indicateur P1, le nettoyage P2 et le modèle P4. Les fenêtres de 15 minutes utilisent la fin de course, et la jointure avec les 49 zones attribue le secteur de départ. Ce choix permet de localiser la qualité du service au point de prise en charge. Une course lente a une vitesse strictement inférieure à 15 km/h. Le dénominateur exclut les vitesses non calculables.

## Résultats expérimentaux
| Mesure | Résultat |
|---|---:|
| Messages du scénario principal | 1 000 |
| Courses nettoyées | 996 |
| Rejets | 4 (0,40 %) |
| Vitesses valides | 988 |
| Courses lentes | 107 (10,83 %) |
| Fenêtres / secteurs | 5 / 10 |
| Agrégats M6 | 39 |
| Comparaisons HDFS / Elasticsearch | 351/351 conformes |
| Doublons / écart de volume | 0 / 0 |
| Revenu total | 22 919,66 $ |
| Exactitude pondérée en streaming | environ 92,31 % |
| Latence médiane / P95 du lot | 12 299 / 12 313 ms |

Le modèle est évalué sur 988 courses avec cible calculable ; cette mesure ne prouve pas sa généralisation sur un jeu indépendant. Les watermarks de 5 et 20 minutes ont été comparés sur un même rejeu de 2 000 messages avec retards injectés. Consulter `resultats/validation_P3/C5/bilan_watermarks.csv` pour les mesures comparatives. Le watermark de 20 minutes reste le défaut ; le choix représente un compromis entre tolérance aux retards et taille de l'état. Les valeurs comparatives exactes doivent être reprises du CSV, non estimées.

## Exécution et passage de relais
Depuis la racine du dépôt, démarrer Docker, initialiser les mappings et vérifier le modèle HDFS :
```powershell
docker compose up -d
docker compose exec spark python3 07_initialiser_elastic.py
docker compose exec namenode hdfs dfs -ls /projet/modeles/M6
```
Sur un environnement préparé, lancer l'archivage puis les indicateurs dans deux terminaux distincts, avant le producteur :
```powershell
docker compose exec spark spark-submit 02_flux_archivage.py
# autre terminal
docker compose exec spark spark-submit 03_flux_indicateurs.py --modele
```
Ne pas republier les mêmes courses dans le scénario principal existant. Pour un nouveau test, utiliser un environnement ou une exécution isolée et contrôler les offsets. Le contrôle du scénario principal existant est :
```powershell
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-01 --nom principal
```
Les checkpoints HDFS sont propres à chaque requête et nom d'exécution ; les identifiants SHA-256 stables évitent de dupliquer les documents lors d'une réécriture. Ne pas changer le watermark d'un checkpoint existant. Kibana : port 5601 ; Elasticsearch : port 9200. Voir `README_Pour_P5.md` pour les champs et unités.

## Preuves et limites
- `resultats/controle.json` : contrôle final ; Kafka contient 3 000 messages dont 2 000 du rejeu isolé.
- `resultats/validation_P3/C3/` : recalcul indépendant et comparaison exhaustive.
- `resultats/validation_P3/C5/` : comparaison des watermarks.
- Audit de présence : 25/25 éléments ; aucun fichier Python compilé à publier.
- Le suivi de progression est échantillonné et ne garantit pas une couverture exhaustive des micro-lots. La reprise après panne et la charge historique complète restent à démontrer. L'acceptation officielle de Kibana en remplacement de Streamlit reste à confirmer. La publication finale et la réception P5 ne sont pas encore attestées.
