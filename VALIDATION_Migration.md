# P3 — Migration Elasticsearch, A7 à A10

Remplacer ensemble les trois fichiers src/ ; ne pas modifier compose.yaml, README_Pour_P5.md ni 07_initialiser_elastic.py. Les règles P2 et les fonctions MLlib P4 restent inchangées. Les mappings existants sont utilisés, y compris pour les essais suffixés. Les données fictives P5 sont exclues des contrôles.

## Décisions et limites
- Bulk API avec remplacement par identifiant SHA-256 déterministe ; dates Spark sérialisées en UTC. Les mesures isolées utilisent id_lot ou requete + id_lot.
- Nouveaux checkpoints elastic_<nom>_<requete> pour ne pas reprendre les offsets de l'ancien sink MongoDB. Ne jamais supprimer un checkpoint en conservant ses index ni changer le watermark pour un nom déjà utilisé. Utiliser un nom inédit pour chaque expérience.
- Progression : recentProgress interrogé toutes les 30 secondes ; seuls les lots avec entrées sont retenus. Les rejets observés ne garantissent pas une couverture exhaustive (arrêt, historique borné, lots sans entrées). Le contrôle signale les trous internes, pas les lots absents aux extrémités.
- Contrôle : comptage brut et distinct séparés, borne locale Toronto, médianes des quantiles par lot (pas des quantiles globaux). Comparer uniquement des périodes et offsets cohérents, après stabilisation. Le contrôle Kafka/HDFS reste global ; il ne constitue pas une preuve d'égalité pour un essai partiel.
- Compilation Python réussie ; tests Spark/Elasticsearch réels réalisés sur un échantillon de 1 000 messages. Les autres scripts de l'archive antérieure ne référencent pas les fonctions MongoDB supprimées ; vérifier les versions locales actuelles avant commit.

## Première validation PowerShell (depuis la racine du dépôt)
```powershell
git status --short
git diff --check
docker compose exec spark python3 -m py_compile commun.py 03_flux_indicateurs.py 06_controle_pipeline.py
docker compose exec spark python3 07_initialiser_elastic.py
docker compose exec namenode hdfs dfs -ls /projet/modeles/M6
```
Ces vérifications ont été effectuées pendant la migration. Ne pas lancer de remise à zéro Docker/HDFS. Le modèle doit être disponible dans HDFS, pas seulement dans Git.

## Bilan final

1 000 messages archivés, 996 nettoyés, 4 rejetés ; 39 agrégats M6, 351 comparaisons indépendantes conformes sur 351, écart de volume nul. Les cinq index principaux sont alimentés. Les essais watermark 5 et 20 minutes sont isolés ; leurs résultats sont dans `resultats/validation_P3/C5/`. Le contrôle final compte 3 000 messages Kafka, dont 2 000 du rejeu expérimental non archivés dans le scénario principal. La reprise après panne et la charge historique complète ne sont pas démontrées.
