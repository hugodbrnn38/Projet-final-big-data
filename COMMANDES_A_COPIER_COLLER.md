# Commandes à copier-coller – Projet INF6303

À exécuter dans PowerShell, **dans le dossier `PROJET_INF6303`**.

```powershell
# 0. Démarrer l'environnement
docker compose up -d --build
docker compose ps

# 1. Vérifier les données fournies
docker compose exec outils python 00_verifier_donnees.py

# Créer le topic Kafka avant de démarrer Spark
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic courses --partitions 6 --replication-factor 1
# 2. Terminal 1 : archivage en continu (laisser tourner)
docker compose exec spark spark-submit 02_flux_archivage.py

# 3. Terminal 2 : historique du 1er au 23 avril (UNE SEULE FOIS)
docker compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
docker compose exec namenode hdfs dfs -du -h /projet

# 4. Profil des anomalies, puis TODO 1 dans src/commun.py
docker compose exec spark spark-submit 04_analyse_lots.py

# 5. Reconstruire la zone nettoyée en rejouant Kafka (après Ctrl+C dans le terminal 1)
docker compose exec namenode hdfs dfs -rm -r -f /projet/nettoyee /projet/checkpoints/zone_nettoyee
docker compose exec spark spark-submit 02_flux_archivage.py

# 6. Analyses en lots (TODO 4) et modèle (TODO 5)
docker compose exec spark spark-submit 04_analyse_lots.py
docker compose exec spark spark-submit --driver-memory 3g 05_entrainement_modele.py

# 7. Démonstration : terminal 2 puis terminal 3
docker compose exec spark spark-submit 03_flux_indicateurs.py --modele
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-24 --au 2026-05-01 --acceleration 60 --retard-pct 2
#    Tableau de bord : http://localhost:8501

# 8. Contrôle de bout en bout
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-24

# Essai d'un autre watermark (rejeu court d'une journée, collections suffixées _wm2)
docker compose exec spark spark-submit 03_flux_indicateurs.py --watermark "2 minutes" --nom wm2
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-30 --au 2026-05-01 --acceleration 120 --retard-pct 5

# Arrêter / reprendre / tout effacer
docker compose stop
docker compose start
docker compose down -v
```

Interfaces : HDFS http://localhost:9870 · Spark http://localhost:4040 (4041, 4042) · Tableau de bord http://localhost:8501
