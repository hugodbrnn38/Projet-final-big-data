# INF6303 – Projet de session : une plateforme de VTC en temps réel

Trousse de départ du projet de session (Automne 2026). Lisez d'abord l'énoncé (`INF6303_Projet_Session_Enonce.pdf`). Ce fichier explique comment **installer**, **lancer** et **remettre** le projet.

## 1. Ce que contient la trousse

```
PROJET_INF6303/
├── compose.yaml                  # tous les services Docker du projet
├── docker/                       # images construites par Docker (Spark, outils, tableau)
├── conf/                         # configuration de Spark (connecteur Kafka, fuseau horaire, journaux)
├── hadoop-config/                # configuration de HDFS
├── src/                          # programmes du pipeline (visibles dans les conteneurs sous /projet/src)
│   ├── commun.py                 # TODO 0-1 : numéro de mandat, nettoyage ; schéma, emplacements, MongoDB
│   ├── 00_verifier_donnees.py    # FOURNI   : contrôle des données fournies (manifeste)
│   ├── 01_producteur.py          # FOURNI   : publication des courses dans Kafka
│   ├── 02_flux_archivage.py      # FOURNI   : Kafka -> HDFS (zone brute, zone nettoyée)
│   ├── 03_flux_indicateurs.py    # TODO 2-3 : Kafka -> fenêtres -> MongoDB : indicateur du mandat, modèle appliqué au flux
│   ├── 04_analyse_lots.py        # TODO 4   : Spark SQL en lots sur l'historique HDFS
│   ├── 05_entrainement_modele.py # TODO 5   : MLlib, prédiction de la cible du mandat
│   └── 06_controle_pipeline.py   # FOURNI   : contrôle de bout en bout (volumes, cohérence, latence)
├── tableau/app.py                # TODO 6   : tableau de bord Streamlit (http://localhost:8501)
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
| mongo | `mongo:8.0.30-noble` | vue de service du tableau de bord |
| spark | `apache/spark:4.2.1-python3` + numpy 2.2.6, pymongo 4.11.3 ; connecteur `spark-sql-kafka-0-10_2.13:4.2.1` | Structured Streaming, Spark SQL, MLlib |
| outils | `python:3.11-slim` + pandas 2.2.3, confluent-kafka 2.6.1 | vérification des données et producteur |
| tableau | `python:3.11-slim` + streamlit 1.40.2, pymongo 4.11.3, pandas 2.2.3, plotly 5.24.1 | tableau de bord |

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

**Avant tout** (TODO 0) : inscrivez le mandat attribué à votre groupe (`"M1"` à `"M8"`) dans la variable `MANDAT` de `src/commun.py`. Il fixe la cible du modèle (étape 05) ; l'indicateur en continu (TODO 2) et l'expérience approfondie en découlent (voir l'énoncé).

Ouvrez PowerShell (ou un terminal) **dans le dossier `PROJET_INF6303`**. Les commandes exactes sont aussi dans `COMMANDES_A_COPIER_COLLER.md`. Prévoyez **trois terminaux** : un pour l'archivage, un pour les indicateurs et un pour le producteur.

### Étape 0 – Démarrer l'environnement (une seule fois, 5 à 10 minutes la première fois)
```powershell
docker compose up -d --build
docker compose ps          # tous les services doivent être « running »
```
Interfaces : HDFS <http://localhost:9870> · Spark <http://localhost:4040> (puis 4041, 4042) · tableau de bord <http://localhost:8501>

### Étape 1 – Vérifier les données fournies
```powershell
docker compose exec outils python 00_verifier_donnees.py
```
Les deux fichiers doivent être « OK ». Sinon, recopiez le dossier `data/` d'origine.

### Étape 2 – Lancer l'archivage en continu (terminal 1, laisser tourner)
```powershell
docker compose exec spark spark-submit 02_flux_archivage.py
```
Le premier lancement télécharge le connecteur Kafka (une minute environ).

### Étape 3 – Charger l'historique (terminal 2)
```powershell
docker compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
```
Environ 1,6 million de courses, en quelques minutes. **Ne relancez pas cette commande** : chaque lancement republie les mêmes courses.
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
Ouvrez <http://localhost:8501> : le tableau de bord se met à jour toutes les 5 secondes.

### Étape 8 – Fiabilité et contrôle
```powershell
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-24
```
- **(a) Reprise** : pendant la démonstration, arrêtez `03` (Ctrl+C), attendez une minute, relancez **la même commande**, puis exécutez `06`, qui compare les comptages du flux (MongoDB) et des lots (HDFS).
- **(b) Retards** : arrêtez d'abord l'exécution principale de `03`. Comparez ensuite deux watermarks sur un rejeu court (une journée), en donnant un nom différent à chaque exécution, par exemple `--watermark "2 minutes" --nom wm2`. Les collections de cette exécution sont suffixées (`_wm2`) et le tableau de bord n'est pas touché.
- **(c) Latence** : la collection `latence` et le fichier `resultats/controle.json` donnent la médiane et le 95e centile.

## 6. Arrêter, reprendre, remettre à zéro

```powershell
docker compose stop          # arrêter (les données HDFS et MongoDB sont conservées)
docker compose start         # reprendre
docker compose down -v       # TOUT effacer (Kafka, HDFS, MongoDB) pour repartir de zéro
```
Attention : les messages Kafka sont perdus à chaque `docker compose down`. Il faut alors refaire les étapes 2 et 3.

## 7. Dépannage

| Symptôme | Solution |
|---|---|
| `spark-submit` s'arrête avec un manque de mémoire | Augmentez la mémoire de Docker ; n'exécutez pas plus de deux programmes Spark à la fois. |
| L'archivage n'écrit rien | Vérifiez que le producteur a bien publié (`docker compose logs kafka`) et que `namenode` et `datanode` tournent. |
| Le tableau de bord reste « en attente » | Lancez `03` **avant** le producteur en mode demo (option `--depart latest`). |
| Erreur sur un checkpoint après une modification du code d'une requête | Changez `--nom` pour repartir de zéro, ou effacez le dossier `/projet/checkpoints/...` correspondant. |
| HDFS en « safe mode » juste après le démarrage | Attendez 30 secondes et relancez. |
| Journaux des services | `docker compose logs --tail=100 <service>` |

## 8. Remise

**Remise unique, avant la première présentation : le 8 décembre 2026, 23 h 59.** Une archive `.zip` contenant : le rapport (PDF), le dossier `src/` complété, `tableau/app.py`, `resultats/` (les fichiers JSON et le plan) et ce `README.md` complété d'une section **Équipe** (numéro de mandat, membres et répartition du travail), les diapositives (PDF) et la vidéo de secours (lien ou fichier). Ne remettez **ni** le dossier `data/`, **ni** les volumes Docker, **ni** les checkpoints.
