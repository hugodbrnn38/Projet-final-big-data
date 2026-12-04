# INF6303 – Projet de session : une plateforme de VTC en temps réel

Trousse de départ du projet de session (Automne 2026). Lisez d'abord l'énoncé (`INF6303_Projet_Session_Enonce.pdf`). Ce fichier explique comment **installer**, **lancer** et **remettre** le projet.

## Équipe et passage de relais

| Ordre | Responsable | À faire et à transmettre |
| --- | --- | --- |
| 1 | **P1 — Ingestion et indicateur du mandat** | Configurer le mandat M6 dans `src/commun.py` (TODO 0), livrer `pipeline.ps1` et documenter l’architecture et l’ingestion. Dans `src/03_flux_indicateurs.py`, joindre les courses à la table des zones, calculer l’indicateur du mandat par fenêtre de temps et publier les agrégats dans Elasticsearch (TODO 2). Transmettre à P2 la procédure de chargement et à P3 le code de l’indicateur, ses champs et sa clé documentaire Elasticsearch. Le chargement historique de référence contient **1 570 915 messages** sur six partitions. |
| 2 | **P2 — Qualité et SQL** | Recréer l'historique sur son ordinateur, quantifier les anomalies dans `04_analyse_lots.py` (TODO 4), puis coder `nettoyer` dans `commun.py` (TODO 1). Rejouer Kafka avec les nouvelles règles et comparer les volumes brut/nettoyé. Ajouter deux requêtes Spark SQL et analyser un plan d'exécution. Partager le code, `resultats/analyse_lots.json`, `resultats/plan_requete.txt` et la procédure pour reconstruire le nettoyé. |
| 3 | **P4 — Modèle** | Recréer ou réutiliser la zone nettoyée, puis lancer `05_entrainement_modele.py` (TODO 5). Comparer au moins deux modèles à une référence sans fuite de données. Transmettre le modèle retenu ou la procédure pour l'entraîner, ses variables et ses métriques à P3. |
| 4 | **P3 — Intégration du flux** | Intégrer l’indicateur de P1 avec les règles de nettoyage de P2 et appliquer au flux le modèle livré par P4 (TODO 3). Configurer les checkpoints et comparer deux watermarks sur un rejeu avec événements en retard. Transmettre à P5 les indices Elasticsearch, leurs champs et les résultats des essais. |
| 5 | **P5 — Tableau de bord et démo** | Réaliser le tableau de bord Kibana (équivalent fonctionnel du TODO 6) et présenter au moins quatre visualisations. Lancer la démo et mesurer la reprise, la latence et le débit. Rassembler les résultats sur le watermark de P3 et approfondir l'expérience prévue par le mandat. |

## Travail sur plusieurs machines

Chaque membre peut cloner le dépôt chez lui. Le dossier `data/` fournit les fichiers de départ. Les messages Kafka, les fichiers HDFS, les indices Elasticsearch et le modèle entraîné sont produits dans l'environnement Docker utilisé pour les exécuter.

- **P2** lance `Initialiser` et `Charger` sur sa machine pour créer l'historique brut, puis suit les étapes 4 et 5 pour analyser les anomalies et reconstruire la zone nettoyée.
- **P4** entraîne le modèle sur une machine où la zone nettoyée est disponible. Sur un clone indépendant, il recrée l'historique et applique les règles de P2 avant l'étape 6.
- **P3** peut lancer les indicateurs sans modèle pour tester M6. Pour tester le flux complet avec `--modele`, le modèle de P4 doit être disponible dans le HDFS utilisé par Spark.
- **P5** peut configurer Kibana chez lui. Pour afficher les résultats du flux complet, il lance le tableau de bord sur l'environnement dont Elasticsearch reçoit les agrégats.

**Pour la présentation, choisir un seul PC de démo.** Y récupérer la version commune du dépôt, préparer l'historique nettoyé et le modèle, puis lancer le flux et le producteur de démo dans l'ordre indiqué à l'étape 7.

## Démarrage rapide sous Windows

**Migration P3 :** privilégier les commandes Docker manuelles ci-dessous. La compatibilité de `pipeline.ps1` et de `COMMANDES_A_COPIER_COLLER.md` avec la migration reste à vérifier. Initialiser les mappings avec `docker compose exec spark python3 07_initialiser_elastic.py` après le démarrage des services. Le modèle doit être disponible dans HDFS avant `--modele`.


Démarrer Docker Desktop, puis ouvrir PowerShell à la racine du dépôt. Dans le **terminal 1** :

```powershell
.\pipeline.ps1 Initialiser
```

Cette commande démarre les services, contrôle le manifeste, crée le topic `courses` à six partitions et lance l'archivage Spark au premier plan. Laisser le terminal ouvert. Quand `zone_brute` et `zone_nettoyee` sont actives dans **Structured Streaming**, ouvrir un **terminal 2** dans le même dossier :

```powershell
.\pipeline.ps1 Charger
```

Charger l'historique une seule fois dans un environnement neuf. Le script refuse de publier si le topic contient déjà des messages. Pour reprendre un environnement existant, garder son historique et ses checkpoints. La borne `--au 2026-04-24` est exclue. Le producteur doit annoncer **1 570 915 messages**. Attendre que Spark termine l'archivage et vérifier la zone brute, comme indiqué à l'étape 3.

**P2** suit ensuite les étapes 4 à 6. Pour le rejeu, garder Kafka en marche, arrêter l'archivage et supprimer seulement la zone nettoyée et son checkpoint, puis redémarrer l'archivage. Attendre la fin de la reconstruction avant les requêtes SQL et l'entraînement.

**P3 et P5** lancent d'abord les indicateurs avec la commande de l'étape 7. Après démarrage de la requête Spark, lancer le producteur dans un autre terminal, par exemple :

```powershell
.\pipeline.ps1 Demo -Du 2026-04-24 -Au 2026-04-25 -Acceleration 60 -RetardPct 2
```

Sans paramètres, `Demo` rejoue du 24 au 30 avril inclus avec une accélération de 60 et 2 % de retards injectés. Pour démarrer sans modèle pendant le développement, omettre `--modele` de la commande Spark. Le tableau de bord est accessible sur <http://localhost:5601>.

## 1. Ce que contient la trousse

```
PROJET_INF6303/
├── pipeline.ps1                   # démarrage, chargement et démo sous Windows
├── compose.yaml                  # tous les services Docker du projet
├── docker/                       # images construites par Docker (Spark, outils, tableau)
├── conf/                         # configuration de Spark (connecteur Kafka, fuseau horaire, journaux)
├── hadoop-config/                # configuration de HDFS
├── src/                          # programmes du pipeline (visibles dans les conteneurs sous /projet/src)
│   ├── commun.py                 # TODO 0-1 : numéro de mandat, nettoyage ; schéma, emplacements, Elasticsearch
│   ├── 00_verifier_donnees.py    # FOURNI   : contrôle des données fournies (manifeste)
│   ├── 01_producteur.py          # FOURNI   : publication des courses dans Kafka
│   ├── 02_flux_archivage.py      # FOURNI   : Kafka -> HDFS (zone brute, zone nettoyée)
│   ├── 03_flux_indicateurs.py    # M6 et TODO 3 : Kafka -> fenêtres -> Elasticsearch : qualité de service et application du modèle
│   ├── 04_analyse_lots.py        # TODO 4   : Spark SQL en lots sur l'historique HDFS
│   ├── 05_entrainement_modele.py # TODO 5   : MLlib, prédiction de la cible du mandat
│   └── 06_controle_pipeline.py   # FOURNI   : contrôle de bout en bout (volumes, cohérence, latence)
├── tableau/app.py                # référence historique du TODO 6 ; remplacée par Kibana (http://localhost:5601)
├── data/                         # DONNÉES FOURNIES : courses, zones, manifeste (ne pas modifier)
└── resultats/                    # résultats JSON produits par les programmes (à remettre)
```

## 2. Prérequis

| Élément | Exigence |
|---|---|
| Docker Desktop | version récente, démarré |
| Mémoire allouée à Docker | **8 Go au minimum** (Docker Desktop › Settings › Resources) |
| Espace disque libre | 15 Go |
| Internet | nécessaire au premier lancement seulement (images Docker, connecteur Kafka) |

## 3. Logiciels et versions (installés automatiquement par Docker)

| Service | Image ou paquet | Rôle |
|---|---|---|
| kafka | `apache/kafka:4.3.0` (KRaft, 1 broker) | ingestion |
| namenode, datanode | `apache/hadoop:3.4.3` | HDFS : zones brute et nettoyée |
| elasticsearch | `docker.elastic.co/elasticsearch/elasticsearch:8.17.4` | vue de service du tableau de bord |
| spark | `apache/spark:4.2.1-python3` + numpy 2.2.6, client Python Elasticsearch ; connecteur `spark-sql-kafka-0-10_2.13:4.2.1` | Structured Streaming, Spark SQL, MLlib |
| outils | `python:3.11-slim` + pandas 2.2.3, confluent-kafka 2.6.1 | vérification des données et producteur |
| kibana | `docker.elastic.co/kibana/kibana:8.17.4` | tableau de bord |

## 4. Données

Les données sont **fournies** dans `data/` : il n'y a rien à télécharger ni à générer.

- **`courses_2026-04.csv.gz`** : 2 060 876 courses d'avril 2026 d'une plateforme de VTC de la région de Gatineau–Ottawa (données simulées par le professeur, structure inspirée des données ouvertes des taxis de New York).
- **`zones.csv`** : les 49 zones (numéro, secteur, nom, latitude, longitude) ; 48 = zone inconnue, 49 = hors de la région.
- **`MANIFESTE.json`** : nombre de lignes et somme SHA-256 de chaque fichier.
- Les données **ne sont pas nettoyées** : leur qualité doit être évaluée (TODO 4) puis assurée (TODO 1).
- **Temps de l'événement** : l'heure de **fin** de course (`fin`), en heure locale.

| Colonne | Signification | Colonne | Signification |
|---|---|---|---|
| `course_id` | identifiant de la course | `zone_depart`, `zone_arrivee` | zones (voir `zones.csv`) |
| `vendeur` | fournisseur de l'application (1 ou 2) | `type_paiement` | 1 carte, 2 espèces, 3 sans frais, 4 litige |
| `debut`, `fin` | prise en charge, dépose | `tarif`, `pourboire` | montants en dollars |
| `passagers` | nombre de passagers | `frais`, `total` | frais de service, montant total |
| `distance_km` | distance parcourue | | |

## 5. Procédure complète

**Mandat configuré (TODO 0)** — M6, qualité de service. La cible du modèle est la classe lente (moins de 15 km/h). L’expérience approfondie porte sur le watermark.

Ouvrez PowerShell (ou un terminal) **dans le dossier `PROJET_INF6303`**. Les commandes exactes sont aussi dans `COMMANDES_A_COPIER_COLLER.md`. Prévoyez **trois terminaux** : un pour l'archivage, un pour les indicateurs et un pour le producteur.

### Étape 0 – Démarrer l'environnement (une seule fois, 5 à 10 minutes la première fois)
```powershell
docker compose up -d --build
docker compose ps          # tous les services doivent être « running »
```
Interfaces : HDFS <http://localhost:9870> · Spark <http://localhost:4040> (puis 4041, 4042) · tableau de bord <http://localhost:5601>

### Étape 1 – Vérifier les données fournies
```powershell
docker compose exec outils python 00_verifier_donnees.py
```
Les deux fichiers doivent être « OK ». Sinon, recopiez le dossier `data/` d'origine.

### Étape 2 – Lancer l'archivage en continu (terminal 1, laisser tourner)
Pour le lancement manuel, créer le topic avant de lancer Spark.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic courses --partitions 6 --replication-factor 1
```

Puis démarrer l'archivage dans le même terminal :
```powershell
docker compose exec spark spark-submit 02_flux_archivage.py
```
Le premier lancement peut télécharger le connecteur Kafka. Avec le script PowerShell, cette étape est exécutée par Initialiser.

### Étape 3 – Charger l'historique (terminal 2)
```powershell
docker compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
```
Le chargement de référence produit 1 570 915 messages. **Ne relancez pas cette commande** : chaque lancement republie les mêmes courses.
Attendez que l'archivage ait tout absorbé (onglet *Structured Streaming* de <http://localhost:4040> : le débit retombe à 0), puis vérifiez :
```powershell
docker compose exec namenode hdfs dfs -du -h /projet
```

### Étape 4 – Explorer la qualité des données, puis écrire le nettoyage (TODO 4 et TODO 1)
```powershell
docker compose exec spark spark-submit 04_analyse_lots.py
```
Complétez d'abord l'exploration de la zone brute dans `04`, puis écrivez vos règles dans la fonction `nettoyer` de `src/commun.py`.

### Étape 5 – Reconstruire la zone nettoyée en rejouant Kafka
Kafka a conservé tous les messages : on efface la zone nettoyée et son checkpoint, et l'archivage la reconstruit avec les nouvelles règles.
```powershell
# terminal 1 : arrêter l'archivage avec Ctrl+C, puis
docker compose exec namenode hdfs dfs -rm -r -f /projet/nettoyee /projet/checkpoints/zone_nettoyee
docker compose exec spark spark-submit 02_flux_archivage.py
```
La zone brute, elle, reprend à son checkpoint : elle n'est pas dupliquée.

### Règles de qualité (P2 : TODO 1 et 4)

Les règles sont dans `nettoyer` (`src/commun.py`). Leurs conditions sont regroupées dans `anomalies()`, que `04` réutilise pour compter chaque anomalie. Les seuils sont `DUREE_MAX_MIN = 240`, `DISTANCE_MAX_KM = 100` et `VITESSE_MAX_KMH = 120`.

| Règle | Action | Constat sur l'historique (1 570 915 messages) |
| --- | --- | --- |
| R1 message illisible ou `fin` absente | rejet | 0 |
| R2 `debut` absent | rejet | 0 |
| R3 durée ≤ 0 ou > 4 h | rejet | 3 222 durées ≤ 0 + 1 566 durées > 4 h (plateau artificiel de 5 h à 29 h) |
| R4 montant négatif | valeur absolue | 4 788 inversions de signe : \|total\| = \|tarif\| + pourboire + frais |
| R5 distance nulle, > 100 km ou vitesse > 120 km/h | distance mise à `null` | 15 857 distances nulles + 606 distances de 300 à 8 998 km |
| R6 passagers ≤ 0 | mis à `null` (remplacé par 1 dans le modèle) | 3 170 (et 15 603 déjà absents) |

Volumes attendus après le rejeu : **1 566 127 courses nettoyées**, soit 4 788 rejets (0,305 %). Dans `resultats/analyse_lots.json`, `bilan_volumes.ecart_avec_nettoyage_en_lots` doit valoir 0. Sinon, la zone nettoyée n'a pas été reconstruite avec les règles actuelles : refaire l'étape 5. Les distances mises à `null` (environ 16 400) gardent la course dans les volumes et le revenu, mais l'excluent des vitesses et de la cible `lente`. Les règles ne gardent aucun état d'une course à l'autre, donc les doublons de `course_id` sont retirés en lots (`dropDuplicates` dans `04` et `05`).

### Étape 6 – Analyses en lots et modèle (TODO 4 et TODO 5)
```powershell
docker compose exec spark spark-submit 04_analyse_lots.py
docker compose exec spark spark-submit --driver-memory 3g 05_entrainement_modele.py
```
Si la mémoire manque pendant l'entraînement, arrêtez l'archivage (Ctrl+C dans le terminal 1) le temps de l'entraînement, puis relancez-le.

### Étape 7 – Démonstration en temps réel (TODO 2, 3 et 6)
```powershell
# terminal 2 : indicateurs en continu (à lancer AVANT le producteur)
docker compose exec spark spark-submit 03_flux_indicateurs.py --modele
# terminal 3 : rejouer la dernière semaine d'avril, une heure de courses par minute
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-24 --au 2026-05-01 --acceleration 60 --retard-pct 2
```
Ouvrez <http://localhost:5601> : configurez le rafraîchissement automatique et les vues de données.

### Indicateur M6 — Qualité de service

Le mandat de l'équipe est **M6** et la présentation est prévue le **9 décembre**. L'indicateur utilise des fenêtres de **15 minutes** selon l'heure de fin de course et un watermark configurable, de **20 minutes** par défaut. Le secteur est celui de la **zone de départ**, obtenu par jointure avec `data/zones.csv`. Les zones absentes de la table sont regroupées sous `Inconnu`.

Une course est lente si sa vitesse est **strictement inférieure à 15 km/h**. Les durées manquantes ou non positives sont exclues des moyennes de durée et de vitesse. Une distance manquante, négative ou non finie exclut la course des mesures de vitesse. La part des courses lentes se calcule sur les courses dont la vitesse est calculable.

La index Elasticsearch `indicateur_mandat` contient un document par couple `debut` et `secteur`. P5 peut afficher `duree_moy_min`, `vitesse_moy_kmh` et `pct_courses_lentes`. Les champs `nb_courses`, `nb_vitesses_valides` et `nb_courses_lentes` donnent le volume et le dénominateur. Le pourcentage vaut `null` quand aucune vitesse n'est calculable. Le champ `fin_fenetre` donne la fin de la fenêtre.

Pour un essai isolé, lancer le flux avant le producteur de démo avec un nom d'exécution distinct. Les résultats M6 apparaissent dans `indicateur_mandat_m6_essai`. P3 pourra réutiliser la même période et les mêmes paramètres de publication pour comparer deux watermarks.

```powershell
docker compose exec spark spark-submit 03_flux_indicateurs.py --nom m6_essai --watermark "20 minutes"
```

### Étape 8 – Fiabilité et contrôle
```powershell
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-24
```
- **(a) Reprise** : pendant la démonstration, arrêtez `03` (Ctrl+C), attendez une minute, relancez **la même commande**, puis exécutez `06`, qui compare les comptages du flux (Elasticsearch) et des lots (HDFS).
- **(b) Retards** : arrêtez d'abord l'exécution principale de `03`. Comparez ensuite deux watermarks sur un rejeu court (une journée), en donnant un nom différent à chaque exécution, par exemple `--watermark "2 minutes" --nom wm2`. Les indices de cette exécution sont suffixées (`_wm2`) et le tableau de bord n'est pas touché.
- **(c) Latence** : l’index `latence` et le fichier `resultats/controle.json` donnent la médiane et le 95e centile.

## 6. Arrêter, reprendre, remettre à zéro

```powershell
docker compose stop          # arrêter (les données HDFS et Elasticsearch sont conservées)
docker compose start         # reprendre
docker compose down -v       # TOUT effacer (Kafka, HDFS, Elasticsearch) pour repartir de zéro
```
Attention : Ne pas utiliser `down -v` sur un environnement à conserver. Vérifier la persistance des volumes avant toute recréation.

## 7. Dépannage

| Symptôme | Solution |
|---|---|
| `spark-submit` s'arrête avec un manque de mémoire | Augmentez la mémoire de Docker ; n'exécutez pas plus de deux programmes Spark à la fois. |
| L'archivage n'écrit rien | Vérifiez que le producteur a bien publié (`docker compose logs kafka`) et que `namenode` et `datanode` tournent. |
| Le tableau de bord reste « en attente » | Lancez `03` **avant** le producteur en mode demo (option `--depart latest`). |
| Erreur sur un checkpoint après une modification du code d'une requête | Changez `--nom` pour repartir de zéro, sans supprimer les checkpoints ni les index existants. |
| HDFS en « safe mode » juste après le démarrage | Attendez 30 secondes et relancez. |
| Journaux des services | `docker compose logs --tail=100 <service>` |

## Validation P3

Voir `LIVRAISON_P3_M6.md`, `VALIDATION_Migration.md` et `README_Pour_P5.md`. Les volumes historiques de référence ci-dessus proviennent de la trousse et ne constituent pas des résultats du test P3.

## 8. Remise

**Remise unique, avant la première présentation : le 8 décembre 2026, 23 h 59.** Une archive `.zip` contenant : le rapport (PDF), le dossier `src/` complété, `tableau/app.py` (exigence originale ; équivalent Kibana à faire confirmer), `resultats/` (les fichiers JSON et le plan) et ce `README.md` complété d'une section **Équipe** (numéro de mandat, membres et répartition du travail), les diapositives (PDF) et la vidéo de secours (lien ou fichier). Ne remettez **ni** le dossier `data/`, **ni** les volumes Docker, **ni** les checkpoints.
