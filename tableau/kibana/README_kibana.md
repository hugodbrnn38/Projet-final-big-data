# Tableau de bord Kibana — mandat M6 (P5)

Ce dossier remplace la vue Streamlit (`tableau/app.py`) par Kibana. Les scripts sont compatibles avec Windows PowerShell 5.1 et se lancent depuis la racine du dépôt, une fois Elasticsearch et Kibana démarrés (`docker compose up -d`).

| Fichier | Rôle |
|---|---|
| `preparer_kibana.ps1` | Alias `vue_*`, fuseau `America/Toronto`, 5 data views à identifiant fixe. Idempotent. |
| `exporter_kibana.ps1` | Exporte data views, visualisations Lens et tableaux de bord vers `tableau_de_bord.ndjson`. |
| `importer_kibana.ps1` | Réimporte `tableau_de_bord.ndjson` (`overwrite=true`). |
| `tableau_de_bord.ndjson` | Objets Kibana enregistrés (créé par l'export). |

Si la politique d'exécution de Windows refuse les scripts téléchargés, l'autoriser pour la session en cours seulement :

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

## Tableau de bord Kibana

### Rôle des alias

Les data views ne pointent **jamais** directement sur un index. Elles pointent sur un alias Elasticsearch `vue_<index>`. Le script fait pointer cet alias vers la source voulue :

| Alias (lu par Kibana) | `-Source demo` (défaut) | `-Source reel` | `-Suffixe wm2` |
|---|---|---|---|
| `vue_indicateurs_15min` | `indicateurs_15min_demo_p5` | `indicateurs_15min` | `indicateurs_15min_wm2` |
| `vue_indicateur_mandat` | `indicateur_mandat_demo_p5` | `indicateur_mandat` | `indicateur_mandat_wm2` |
| `vue_erreur_modele` | `erreur_modele_demo_p5` | `erreur_modele` | `erreur_modele_wm2` |
| `vue_latence` | `latence_demo_p5` | `latence` | `latence_wm2` |
| `vue_progression` | `progression_demo_p5` | `progression` | `progression_wm2` |

- Les visualisations et les tableaux de bord construits sur les données fictives fonctionnent **sans modification** sur les données réelles ou sur un essai. Les mappings des index réels et des index de démo sont identiques (vérifié le 2026-12-03, voir `docs_cours/ENVIRONNEMENT.md`).
- La bascule des 5 alias se fait en **une seule requête** `POST /_aliases` (remove de l'ancien index et add du nouveau) : Kibana ne voit jamais un état intermédiaire.
- Relancer le script avec la même source ne change rien. Si un index cible manque, le script s'arrête **avant** toute modification. Avec `-IgnorerAbsents`, il retire seulement les alias dont la cible manque.

### Data views créées (identifiants fixes)

| Identifiant | Nom | Alias | Champ de temps | Champs calculés (Painless) |
|---|---|---|---|---|
| `p5-indicateurs-15min` | Indicateurs 15 min | `vue_indicateurs_15min` | `debut` | — |
| `p5-indicateur-mandat` | Indicateur M6 – qualité de service | `vue_indicateur_mandat` | `debut` | `vitesse_x_valides` = vitesse_moy_kmh × nb_vitesses_valides ; `duree_x_courses` = duree_moy_min × nb_courses |
| `p5-erreur-modele` | Erreur du modèle | `vue_erreur_modele` | `debut` | `exactitude_x_courses`, `prediction_x_courses`, `cible_x_courses` (× nb_courses) |
| `p5-latence` | Latence | `vue_latence` | `ts` | — |
| `p5-progression` | Progression | `vue_progression` | `ts` | — |

Les champs calculés ne sont émis que si leurs deux opérandes sont présents (`doc[...].size() != 0`). Ils servent à calculer des **moyennes pondérées** correctes dans Lens. Par exemple, vitesse moyenne d'un secteur = `sum(vitesse_x_valides) / sum(nb_vitesses_valides)`, et non la moyenne des moyennes. Même principe pour la part des courses lentes : `100 * sum(nb_courses_lentes) / sum(nb_vitesses_valides)`.

### Passer d'une source à l'autre

```powershell
# Données fictives (développement du tableau de bord)
.\tableau\kibana\preparer_kibana.ps1 -Source demo

# Données réelles produites par 03 (exécution « principal »)
.\tableau\kibana\preparer_kibana.ps1 -Source reel

# Essai de watermark lancé avec : spark-submit 03_flux_indicateurs.py --nom wm2 --watermark "2 minutes"
.\tableau\kibana\preparer_kibana.ps1 -Suffixe wm2
# Essai sans --modele : erreur_modele_wm2 n'existe pas, retirer seulement cet alias
.\tableau\kibana\preparer_kibana.ps1 -Suffixe wm2 -IgnorerAbsents
```

Après une bascule, recharger la page de Kibana et ajuster la plage de temps :
- **démo :** du 24 avril 2026 00:00 au 25 avril 2026 00:00 (heure de Toronto) ;
- **réel :** la période rejouée par le producteur, pour `debut` ; l'heure réelle de l'exécution, pour `ts` dans Latence et Progression.

### Exporter et importer le tableau de bord

```powershell
# Après chaque modification dans Kibana : sauvegarder dans le dépôt
.\tableau\kibana\exporter_kibana.ps1

# Sur un autre poste, ou après « docker compose down -v »
.\tableau\kibana\preparer_kibana.ps1 -Source demo
.\tableau\kibana\importer_kibana.ps1
```

L'export inclut les data views, les visualisations Lens et les tableaux de bord, avec toutes leurs références (`includeReferencesDeep`). Le script `preparer_kibana.ps1` doit être lancé **avant** l'import : il crée les alias que les data views interrogent. Il règle aussi le fuseau, qui ne fait pas partie de l'export.

### Points de vigilance

- **Fuseau :** `dateFormat:tz = America/Toronto`. Les données de démo sont stockées en UTC avec un fuseau explicite (`+00:00`). À revérifier quand `03` écrira dans Elasticsearch : si les dates arrivent sans fuseau, il faut corriger l'écriture dans `03`, pas l'affichage de Kibana.
- **Secteurs :** la démo ne contient que « Secteur fictif A/B ». Ne fixer ni filtre ni couleur sur ces valeurs : les données réelles utilisent les secteurs de `data/zones.csv`.
- **Index d'essai `_<nom>` :** `03` les crée au démarrage, avant toute écriture, en appelant `initialiser()` de `07_initialiser_elastic.py` avec le suffixe `_<nom>`. Ils ont donc le même mapping strict (`dynamic: strict`) que les index réels et `_demo_p5`. Les cinq index sont créés, y compris `erreur_modele_<nom>` sans `--modele` (il reste alors vide). Le nom accepté par `03 --nom` et par `-Suffixe` est `[a-z0-9][a-z0-9_-]*`.
- **Données fictives :** les index `_demo_p5` ne contiennent pas de mesures. Aucune capture faite sur la démo ne doit servir de résultat dans le rapport.
