# outils_P5 — analyse de l'expérience watermark (M6)

`watermark_P5.py` compare les cinq essais de watermark (`p5_wm2`, `p5_wm5`, `p5_wm10`, `p5_wm20`, `p5_wm30`), rejoués sur le 29 avril 2026 de 06:00 à 10:00. Pour chaque essai, il :

- lit, **en lecture seule**, les index Elasticsearch `indicateurs_15min_p5_wmX` et `progression_p5_wmX` sur `http://localhost:9200`, ainsi que les contrôles `resultats/controle_p5_wmX.json` produits par `06_controle_pipeline.py` ;
- calcule les courses perdues par rapport aux courses **distinctes** de la zone nettoyée de HDFS. Le champ `ecart` de 06 n'est pas utilisé : il compte les doublons dus aux rejeux successifs ;
- calcule aussi la perte par fenêtre (par rapport à l'essai de 30 min), l'état (maximum et moyenne) et les rejets par requête, ainsi que la latence ;
- écrit `resultats/watermark_P5.json`, `resultats/watermark_P5.csv` et `rapport/captures/watermark_P5.png`.

## Exécution

Le script s'exécute **sur l'hôte, pas dans Docker**. Il lui faut Elasticsearch accessible sur le port 9200 (`docker compose up -d`) et les cinq essais déjà terminés et contrôlés.

Seule dépendance : `matplotlib`. Installez-la dans un environnement virtuel. Depuis la racine du dépôt, sous PowerShell :

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install matplotlib
.venv\Scripts\python -X utf8 outils_P5/watermark_P5.py .
```

Le seul argument est le chemin de la racine du dépôt (ici `.`). Le script écrase les trois fichiers de sortie et affiche un résumé par essai, puis la perte par fenêtre.

Le nombre de messages publiés (14 596) est fixé dans le script : il provient de la sortie du producteur et n'est pas mesuré dans Elasticsearch.
