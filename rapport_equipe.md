# Une plateforme de VTC en temps réel

**INF6303 — Techniques d’analyse des mégadonnées**
**Équipe 6 · Mandat M6 — Qualité de service**
Université du Québec en Outaouais · Département d’informatique et d’ingénierie
Travail présenté à Ndah Daniel Yapi, Ph. D.
Agouanet Franklin Platini · Deberne Hugo · El Hajjaji Sabra · Kanjiep Kepgnou Mikael · Kapawa Gaston Raphaël
Automne 2026


## 1. Introduction

Une plateforme de véhicules de transport avec chauffeur (VTC) doit pouvoir suivre sa demande, ses revenus et la qualité du service à mesure que les courses se terminent. Dans la région de Gatineau–Ottawa, l’exploitant souhaite notamment repérer les secteurs où les déplacements ralentissent. Une vue en temps réel permet de détecter ces variations au cours de la journée. L’historique sert à les comparer et à entraîner un modèle de prédiction.

Le **mandat M6** porte sur la qualité de service. Une course est dite lente si sa vitesse moyenne est **strictement inférieure à 15 km/h**. L’indicateur en continu calcule, par secteur de départ, la durée moyenne, la vitesse moyenne et la part des courses lentes. Le modèle estime la classe lente à partir des variables supposées disponibles à la prise en charge. L’évaluation expérimentale approfondit la gestion des événements en retard par le *watermark*.

L’étude repose sur des courses simulées d’avril 2026 fournies avec l’énoncé. L’historique du **1er au 23 avril** sert au nettoyage, aux analyses en lots et à l’apprentissage. Les courses du **24 au 30 avril** servent aux rejeux de démonstration. Le rapport décrit d’abord l’architecture, l’ingestion et la qualité des données (sections 2 à 4), puis les indicateurs, les analyses SQL et le modèle (sections 5 à 7). Il présente enfin les essais de fiabilité, le tableau de bord et les limites du déploiement (sections 8 à 10).

---

## 2. Architecture

La plateforme traite les courses de VTC de Gatineau–Ottawa selon deux usages. En continu, elle suit l’activité et la qualité du service à mesure que les courses se terminent. En lots, elle exploite l’historique pour analyser les déplacements et entraîner le modèle du mandat M6, qui prédit si une course sera lente. Docker Compose réunit les services et leurs configurations pour que les membres de l’équipe puissent recréer l’environnement sur leur machine.

```mermaid
flowchart LR
    A["Fichier des courses"] --> B["Producteur Python"]
    B --> K["Kafka · topic courses"]
    K --> R["Spark · archivage"]
    R --> X["HDFS · zone brute"]
    R --> Y["HDFS · zone nettoyée"]
    X --> Q["Diagnostic des anomalies"]
    Y --> S["Analyses Spark SQL"]
    Y --> M["Entraînement MLlib"]
    K --> F["Spark · indicateurs M6"]
    M -.->|Modèle MLlib chargé depuis HDFS| F
    F --> D["Elasticsearch · agrégats"]
    D --> T["Tableau de bord Kibana"]
```

*Figure 2.1 — Trajet des courses depuis le fichier source jusqu’au stockage historique et au tableau de bord. Le lien en pointillé représente le chargement du modèle MLlib entraîné dans la branche historique.*

Kafka découple le producteur des traitements Spark. L’archivage conserve à la fois les messages d’origine pour l’analyse des anomalies et les courses nettoyées pour Spark SQL et MLlib. La voie en continu applique les mêmes règles de nettoyage avant de calculer les agrégats. Elasticsearch indexe les résultats agrégés. Kibana interroge ces index pour afficher les indicateurs et filtrer par période ou secteur. La trousse utilisait MongoDB et Streamlit pour ces deux rôles. La migration est décrite à la section 5.5.

Le projet présente une organisation de type **Lambda**, avec une voie en continu pour la consultation et une voie en lots pour les analyses et l’apprentissage. Le rejeu de Kafka reprend un principe de **Kappa**. Quand les règles de nettoyage changent, la zone nettoyée peut être reconstruite à partir des mêmes messages. La section 4 décrit le rejeu effectué avec les règles de l’équipe.

---

## 3. Ingestion et stockage

### 3.1 Chargement de l’historique

Le producteur Python lit le fichier fourni et publie une course par message JSON dans le topic `courses`. Le chargement historique retient les courses dont l’heure de fin est comprise entre le 1er avril 2026 inclus et le 24 avril exclu. Sur les 2 060 876 lignes du fichier vérifié, le producteur a publié **1 570 915 messages** en **30,3 s**. Son journal annonce un débit de **51 881 messages/s**, qui mesure la publication vers Kafka. L’archivage Spark se poursuit après la fin de la publication.

Lors du premier démarrage, Spark a tenté de lire `courses` avant sa création et a renvoyé `UnknownTopicOrPartitionException`. La procédure crée désormais le topic avant de démarrer l’archivage. Le script `pipeline.ps1` sépare l’initialisation des services, le chargement historique et le rejeu de démonstration. Pour l’historique, il vérifie que le topic est vide avant d’exécuter le producteur, afin d’éviter une republication accidentelle sur un environnement déjà utilisé.

### 3.2 Clé Kafka et répartition mesurée

Le topic comporte six partitions. La clé `zone_depart` permet de regrouper les courses d’une même zone de départ dans une même partition. Le regroupement donne un ordre au sein de la partition selon la publication. L’heure de fin reste la référence du calcul des fenêtres, notamment lorsque des courses arrivent en retard.

*Tableau 3.1 — Messages archivés par partition Kafka pour l’historique du 1er au 23 avril.*

| Partition | Messages | Part du total |
| ---: | ---: | ---: |
| 0 | 159 996 | 10,2 % |
| 1 | 527 852 | 33,6 % |
| 2 | 183 478 | 11,7 % |
| 3 | 286 922 | 18,3 % |
| 4 | 231 103 | 14,7 % |
| 5 | 181 564 | 11,6 % |
| **Total** | **1 570 915** | **100 %** |

Les parts individuelles sont arrondies. Avec une distribution uniforme, chaque partition recevrait environ 16,7 % des messages. La partition 1 en reçoit 33,6 %, environ 3,3 fois le volume de la partition 0. Ce résultat met en évidence le compromis de la clé choisie. Elle regroupe les courses par zone, mais une partition plus chargée peut limiter le parallélisme effectif. Le comptage a été réalisé dans HDFS à partir de la colonne `partition` conservée dans la zone brute.

### 3.3 Organisation de HDFS

La zone `/projet/brute` conserve le JSON reçu, la clé Kafka, le numéro de partition, l’offset et l’horodatage Kafka. Les fichiers sont organisés par date de réception, qui correspond au jour de publication pendant le rejeu. La zone `/projet/nettoyee` contient les colonnes typées après application des règles de qualité. Ses fichiers sont organisés par date de fin de course pour les analyses par période. Chaque requête d’archivage possède un checkpoint distinct. Le rejeu du nettoyé décrit en section 4 conserve ainsi le checkpoint de la zone brute.

Le comptage PySpark a retrouvé **1 570 915 lignes** dans la zone brute, soit le même nombre que dans le journal du producteur. Le résultat `zone_brute_messages` dans `resultats/analyse_lots.json` confirme ce total.

### 3.4 Documents Elasticsearch et écritures idempotentes

La collection `indicateurs_15min` contient un document par début de fenêtre. La collection `indicateur_mandat` contient un document par couple début de fenêtre et secteur. Spark génère un identifiant `_id` stable à partir de ces champs. L’opération d’indexation Elasticsearch crée le document à la première écriture et le remplace lors des écritures suivantes sous le même identifiant. Si un micro-lot est retraité, le même agrégat cible le même document. Cette propriété évite la duplication des documents d’agrégats lors d’une réécriture. Deux événements identiques publiés dans Kafka peuvent toutefois contribuer deux fois au calcul, comme expliqué en section 4.

---

## 4. Qualité des données

### 4.1 Anomalies observées et règles retenues

La qualité a été évaluée sur la zone brute de HDFS, qui conserve les 1 570 915 messages de l'historique tels que reçus (programme `04_analyse_lots.py`, TODO 4). Les conditions d'anomalie sont définies une seule fois, dans la fonction `anomalies()` de `commun.py` : le programme 04 s'en sert pour les compter et la fonction `nettoyer()` (TODO 1) pour les traiter, ce qui garantit que le diagnostic et le traitement ne divergent pas.

Aucun doublon et aucun code hors de son domaine (zones, vendeur, type de paiement) n'ont été trouvés. Les 31 285 tarifs nuls correspondent exactement aux courses « sans frais » et sont légitimes. Le tableau 4.1 présente les six règles retenues, numérotées comme dans la fonction `nettoyer()`, avec le nombre de messages concernés.

*Tableau 4.1 – Règles de qualité et anomalies mesurées dans la zone brute (1 570 915 messages)*

| Règle | Anomalie | Cas | Part | Action |
| --- | --- | ---: | ---: | --- |
| R1 | Message illisible ou heure de fin absente | 0 | 0 % | rejet |
| R2 | Heure de début absente | 0 | 0 % | rejet |
| R3 | Durée négative (début après la fin) | 3 222 | 0,21 % | rejet |
| R3 | Durée supérieure à 4 h | 1 566 | 0,10 % | rejet |
| R4 | Montant négatif | 4 788 | 0,31 % | correction : valeur absolue |
| R5 | Distance nulle | 15 857 | 1,01 % | correction : distance mise à `null` |
| R5 | Distance supérieure à 100 km | 606 | 0,04 % | correction : distance mise à `null` |
| R6 | Nombre de passagers égal à 0 | 3 170 | 0,20 % | correction : mis à `null` |
| – | Nombre de passagers absent (déjà `null`) | 15 603 | 0,99 % | aucune (remplacé par 1 dans le modèle) |

R1 et R2 ne détectent rien dans l'historique, mais elles sont conservées comme garde-fous pour le flux de démonstration. De même, le contrôle de vitesse de R5 (plus de 120 km/h) ne détecte aucun cas supplémentaire une fois les distances aberrantes neutralisées.

Les règles suivent un principe unique : **si l'horodatage n'est pas fiable, la course est rejetée ; si seule une mesure est fausse, elle est neutralisée et la course est conservée.** L'heure de fin détermine la fenêtre à laquelle la course contribue ; une course aux horodatages contradictoires ne peut pas être placée dans le temps. À l'inverse, une course dont seule la distance est fausse a bien eu lieu et a rapporté un revenu.

Les seuils découlent des distributions. Au-delà d'une heure, le nombre de courses décroît naturellement par tranche d'une heure (41 398, 1 738, 109, puis 6), puis se stabilise autour de 60 par heure jusqu'à 29 h : ce plateau artificiel justifie le seuil de **240 min**. Les distances décroissent jusqu'à 69 km, puis aucune n'apparaît avant 300 km, et les valeurs suivantes atteignent 8 998 km : le seuil de **100 km** se situe dans ce vide. Enfin, les 4 788 totaux négatifs vérifient tous |total| = |tarif| + pourboire + frais : ce sont des inversions de signe, et non des remboursements.

La règle R5 est essentielle pour le mandat M6. Une distance nulle donnerait une vitesse de 0 km/h, donc une fausse course « lente ». Mise à `null`, la distance laisse la course dans les volumes et le revenu, mais l'exclut des vitesses et de la cible du modèle. Toutes les règles portent sur une course à la fois, sans état : elles s'appliquent à l'identique en continu (02, 03) et en lots (04, 05). La déduplication, qui exigerait un état en continu, est faite en lots (`dropDuplicates`).

### 4.2 Effet du nettoyage sur les volumes

La zone nettoyée a été reconstruite en rejouant Kafka, après avoir effacé la zone nettoyée et son checkpoint. Elle contient **1 566 127 courses** : 4 788 ont été rejetées (0,305 %), toutes pour une durée invalide. Ce nombre est égal, par coïncidence, à celui des montants négatifs, qui sont corrigés et non rejetés. Recalculé en lots sur la zone brute, le même nettoyage donne exactement le même volume (écart nul), ce qui confirme que le rejeu est complet et que les règles se comportent de la même façon en continu et en lots.

![Requêtes de l'archivage après le rejeu](rapport/captures/rejeu_requetes.png)

*Figure 4.1 – Requêtes de l'archivage après le rejeu. La zone nettoyée a été reconstruite en six micro-lots (0 à 5) ; la zone brute, reprise à son checkpoint, n'a traité aucun message (NaN) et n'a donc pas été dupliquée.*

À l'échelle d'un micro-lot (figure 4.2), le filtre des règles de rejet conserve 70 717 des 70 931 messages lus, soit 0,30 % de rejets, conforme au taux global. Les corrections sont des projections qui ne suppriment aucune ligne.

![Plan d'un micro-lot de la zone nettoyée](rapport/captures/microlot_nettoyage.png)

*Figure 4.2 – Plan d'un micro-lot de la zone nettoyée : le filtre applique les rejets, la projection les corrections.*

**Limites.** Les seuils, fixés sur avril 2026, rejetteraient à tort de vraies courses de plus de 4 h (pont fermé, tempête). Et un doublon publié pendant la démonstration serait pris en compte deux fois dans un agrégat du flux, puisque la déduplication n'est faite qu'en lots ; `dropDuplicatesWithinWatermark` le traiterait en continu, au prix d'un état supplémentaire.

---

## 5. Traitement en continu

### 5.1 Indicateurs de l’activité et du mandat M6

Le programme `03_flux_indicateurs.py` lit les courses dans Kafka, les décode et applique le nettoyage commun. Les deux requêtes utilisent des fenêtres fixes de **15 minutes** définies par l’heure de fin de course (`fin`). Ce choix attribue l’événement à la période où la course s’est terminée, même si le producteur l’envoie plus tard. La fenêtre de 15 minutes permet de suivre les changements de rythme à l’intérieur d’une heure tout en regroupant plusieurs courses pour le calcul des moyennes.

La requête globale calcule le nombre de courses, le revenu total, la distance moyenne et la durée moyenne. L’indicateur M6 ajoute un niveau géographique. Une jointure gauche en diffusion associe le flux à la petite table statique `zones.csv` sur `zone_depart`. Le secteur de prise en charge indique où commence le service observé. Les courses dont la zone ne correspond à aucune entrée sont conservées sous `Inconnu`.

### 5.2 Calcul de l’indicateur de qualité de service

Pour chaque secteur et fenêtre, M6 publie le nombre de courses, la durée moyenne, la vitesse moyenne et la part des courses lentes. La vitesse individuelle s’obtient en divisant la distance parcourue en kilomètres par la durée en heures. Une course est classée lente si sa vitesse est **strictement inférieure à 15 km/h**. Une course qui atteint exactement 15 km/h est classée dans l’autre catégorie.

La durée moyenne utilise les durées strictement positives. La vitesse exige en plus une distance connue, finie et non négative après nettoyage. Le dénominateur de la part de courses lentes est le nombre de vitesses calculables. Par exemple, lorsqu’une distance est neutralisée par la règle R5, la course contribue encore au volume et, si sa durée est valide, à la durée moyenne. Elle sort du calcul de la vitesse et du pourcentage de courses lentes. Quand une fenêtre ne contient aucune vitesse calculable, ce pourcentage est enregistré comme valeur manquante (`null`). Les champs `nb_vitesses_valides` et `nb_courses_lentes` permettent de lire le pourcentage avec les effectifs qui le composent.

### 5.3 Gestion des retards et publication

Le watermark est appliqué à `fin` et réglable avec `--watermark`. La configuration initiale de **20 minutes** sert de point de départ pour conserver une marge face aux retards tout en bornant l’état conservé par Spark. L’expérience M6 de la section 8 doit comparer cette configuration à une autre sur un rejeu comparable, à partir des événements écartés et des effets sur les résultats.

Les agrégats sont publiés en mode `update`. Lorsqu’un micro-lot modifie une fenêtre, Spark envoie les nouvelles valeurs à Elasticsearch avec la clé décrite en section 3. Le déclenchement configuré toutes les cinq secondes permet de publier les changements régulièrement. Les checkpoints HDFS conservent la progression et l’état de chaque requête. Un nom d’exécution distinct permet de comparer plusieurs watermarks avec leurs propres checkpoints et index Elasticsearch. L’application du modèle au flux est décrite à la section 5.4.

### 5.4 Intégration du modèle au flux (P3 — TODO 3)

Le modèle retenu par P4 (section 7) a été chargé depuis `hdfs://namenode:9000/projet/modeles/M6`. Le `PipelineModel` comprend un `OneHotEncoderModel`, un `VectorAssembler` et un `DecisionTreeClassificationModel` de profondeur 8, comportant 93 nœuds et utilisant 104 caractéristiques. Le programme 03, lancé avec `--modele`, applique la fonction `agregat_qualite_classification` au flux nettoyé. Les courses sans vitesse exploitable sont exclues de l'évaluation. La requête agrège la cible réelle, la prédiction et leur concordance par fenêtre de 15 minutes.

### 5.5 Migration de la couche de consultation (P3)

Dans l’implémentation finale, Elasticsearch 8.17.4 et Kibana remplissent les rôles attribués à MongoDB et Streamlit dans la trousse initiale. Kafka, Spark et HDFS conservent leurs rôles. Le script `07_initialiser_elastic.py` initialise les indices et leurs mappings ; `commun.py` centralise les écritures, et `03_flux_indicateurs.py` publie les agrégats en mode `update` avec `foreachBatch`. Les identifiants déterministes, calculés à partir des clés métier, limitent les duplications de documents lors des réécritures. Chaque requête conserve son checkpoint HDFS.

Les cinq indices sont `indicateurs_15min`, `indicateur_mandat`, `erreur_modele`, `latence` et `progression`. Les essais de watermark utilisent des indices suffixés et des checkpoints distincts, sans modifier les résultats du pipeline principal. La section 9 présente l’export Kibana et la procédure de reproduction des tableaux de bord.

---

## 6. Analyses en lots

Les requêtes portent sur la zone nettoyée, dédupliquée sur `course_id`, jointe à la table des zones. La part des courses lentes (moins de 15 km/h) est calculée sur les courses dont la vitesse est connue, selon la même définition que l'indicateur M6 en continu. La requête 1, fournie, montre que les zones les plus rentables sont au centre d'Ottawa (Centre-ville : 164 668 courses, 3,34 M$). Les requêtes 2 et 3, conçues pour M6, cherchent **où**, **quand** et **sur quels trajets** le service ralentit. Leur code figure à l'annexe C.

### 6.1 Requête 2 : où et quand le service ralentit-il ?

La requête calcule, par secteur de départ et par période, la vitesse moyenne et la part des courses lentes. Le tableau 6.1 compare la pointe du soir en semaine (15 h à 19 h) au reste de la semaine ; la pointe du matin donne des valeurs presque identiques.

*Tableau 6.1 – Part des courses lentes et vitesse moyenne par secteur de départ*

| Secteur | Pointe du soir | Hors pointe | Facteur |
| --- | ---: | ---: | ---: |
| Ottawa-Centre | 65,7 % (13,9 km/h) | 23,8 % (18,6 km/h) | × 2,8 |
| Hull | 60,5 % (14,5 km/h) | 16,9 % (19,7 km/h) | × 3,6 |
| Gatineau | 25,9 % (18,1 km/h) | 7,4 % (24,7 km/h) | × 3,5 |
| Ottawa-Ouest | 21,4 % (18,7 km/h) | 7,3 % (25,9 km/h) | × 2,9 |
| Ottawa-Est | 19,7 % (18,9 km/h) | 5,4 % (26,0 km/h) | × 3,6 |
| Aéroport | 17,6 % (19,2 km/h) | 7,3 % (26,8 km/h) | × 2,4 |

Les ralentissements se concentrent dans les deux centres-villes : en pointe, deux courses sur trois partant d'Ottawa-Centre sont lentes, et la vitesse moyenne y passe sous le seuil de 15 km/h. Partout, la pointe multiplie la part des courses lentes par 2,4 à 3,6. La fin de semaine se comporte comme la semaine hors pointe (23,9 % contre 23,8 % à Ottawa-Centre) : ce sont les déplacements domicile-travail qui causent les ralentissements. Pour l'indicateur en continu, ces valeurs servent de référence : 65 % de courses lentes à Ottawa-Centre est normal à 17 h, mais anormal un samedi.

### 6.2 Requête 3 : les traversées entre Gatineau et Ottawa sont-elles plus lentes ?

La région est coupée par la rivière des Outaouais. La requête rattache chaque zone à sa province d'après son secteur, à l'aide de deux jointures avec la table des zones (départ et arrivée), puis compare quatre types de trajets en pointe et hors pointe (tableau 6.2).

*Tableau 6.2 – Types de trajets en pointe (semaine, 7 h-10 h et 15 h-19 h) et hors pointe (reste du temps)*

| Trajet | Courses | Distance moy. | Durée hors pointe → pointe | Courses lentes hors pointe → pointe |
| --- | ---: | ---: | --- | --- |
| Gatineau vers Ottawa | 316 602 | 8,3 km | 20,4 → 28,4 min | 8,2 % → 38,0 % (× 4,6) |
| Ottawa vers Gatineau | 262 082 | 7,9 km | 20,2 → 27,8 min | 9,8 % → 43,4 % (× 4,4) |
| Interne au Québec | 314 948 | 6,0 km | 15,3 → 21,1 min | 14,7 % → 41,5 % (× 2,8) |
| Interne à l'Ontario | 644 515 | 4,9 km | 13,5 → 18,2 min | 23,0 % → 57,1 % (× 2,5) |

Les traversées sont les trajets les plus pénalisés par la pointe : pour la même distance, elles durent 8 minutes de plus et leur part de courses lentes est multipliée par plus de quatre, contre moins de trois pour les trajets internes. Hors pointe, au contraire, ce sont les trajets les plus fluides. Les ponts forment donc un goulot d'étranglement propre aux heures de pointe, sur des trajets qui représentent 38 % de l'activité. Le passage d'une province à l'autre serait une variable utile pour le modèle de la section 7. Les trajets internes à l'Ontario restent les plus lents dans l'absolu (57,1 %), car ils sont courts et concentrés dans Ottawa-Centre.

**Limites.** La vitesse moyenne donne le même poids à toutes les courses, quelle que soit leur longueur. Les périodes reposent sur l'heure de prise en charge. Enfin, le pont réellement emprunté n'est pas connu.

### 6.3 Analyse du plan d'exécution de la requête 3

Le plan physique (`explain("formatted")`, fichier `resultats/plan_requete3.txt`) se résume en quatre étapes, séparées par des échanges de données entre partitions (*shuffles*).

*Tableau 6.3 – Étapes du plan d'exécution de la requête 3*

| Étape | Opérateurs Spark | Ce qui se passe | Volume |
| --- | --- | --- | --- |
| 1. Lecture | `Scan json` | Lecture de la zone nettoyée : seules 6 des 15 colonnes sont lues | 1,57 M lignes |
| 2. Déduplication | `HashAggregate` → `Exchange` → `HashAggregate` | Les lignes sont regroupées par `course_id` pour éliminer les doublons : **c'est le shuffle le plus coûteux** | 143,4 MiB échangés |
| 3. Jointures | 2 × `BroadcastHashJoin` | La table des zones est copiée vers chaque tâche ; les courses ne sont pas déplacées | 47 zones diffusées une seule fois |
| 4. Agrégation | `HashAggregate` → `Exchange` → `HashAggregate` | Des moyennes partielles par partition, puis combinées | 64 lignes, 8,5 KiB échangés → 8 lignes |

Quatre optimisations de Spark ressortent :

- **Élagage des colonnes.** Le lecteur JSON ne garde que les colonnes utiles à la requête.
- **Jointure par diffusion réutilisée.** La table des zones est diffusée une seule fois ; la seconde jointure réutilise cette diffusion (`ReusedExchange`) au lieu de la recalculer.
- **Poussée des prédicats.** La condition « province connue », écrite après les jointures, est appliquée dès la lecture de `zones.csv` : seules 47 zones sont diffusées, au lieu de 49 dans la requête 1.
- **Agrégation en deux phases.** Grâce aux moyennes partielles, 1,57 million de lignes se réduisent à 64 avant d'être échangées.

Le point faible est la déduplication : elle déplace 143 MiB alors que l'historique ne contient aucun doublon, et chaque requête la refait. Mettre en cache la table dédupliquée, ou l'écrire une fois pour toutes en Parquet (format en colonnes, à lecture vectorisée), réduirait fortement ce coût.

---

## 7. Modèle de prédiction

La cible du mandat M6 est binaire : une course est lente (`cible = 1`) lorsque sa vitesse est strictement inférieure à 15 km/h. Le modèle n'utilise que ce qui est connu à la prise en charge, soit les variables de `caracteristiques()` : distance du trajet, heure et jour de la prise en charge, nombre de passagers (1 si la valeur a été neutralisée) et zones de départ et d'arrivée. La durée, le tarif, le pourboire, les frais, le total, le type de paiement et la vitesse ne sont pas des variables : la vitesse sert seulement à construire l'étiquette, une fois la course terminée.

### 7.1 Protocole, sans fuite

Les courses viennent de la zone nettoyée, dédupliquées sur `course_id`, avec une distance exploitable et une durée d'au plus 180 minutes, comme le prévoit le programme fourni. Le découpage suit l'heure de fin, le temps de l'événement :

| Jeu | Période observée | Courses | Part de courses lentes |
| --- | --- | ---: | ---: |
| Entraînement | 1er avril 00:02 au 16 avril 23:59 | 1 066 315 | 26,38 % |
| Test | 17 avril 00:00 au 23 avril 23:59 | 483 291 | 26,41 % |

La dernière course d'entraînement se termine le 16 avril à 23:59:59 et la première du test le 17 avril à 00:00:01. Aucun `course_id` n'est présent dans les deux jeux. Le seuil de décision de chaque modèle est choisi sur l'entraînement, en maximisant le F1 de la classe lente ; le test n'est lu qu'ensuite, une seule fois.

### 7.2 Comparaison

La référence prédit toujours la classe majoritaire, ici « non lente ». Elle obtient 73,59 % d'exactitude et un F1 nul sur la classe lente : elle n'annonce jamais le cas qui intéresse le mandat. Les trois modèles MLlib sont une régression logistique (fournie), un arbre de décision et une forêt de 40 arbres. Les hyperparamètres des arbres (profondeur 8, graine 6) ont été fixés avant de lire le test.

*Tableau 7.1 – Métriques sur le test du 17 au 23 avril*

| Modèle | Exactitude | Précision lente | Rappel lente | F1 lente | AUC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Classe majoritaire | 0,7359 | 0,0000 | 0,0000 | 0,0000 | — |
| Régression logistique (seuil 0,33) | 0,6955 | 0,4532 | 0,7406 | 0,5623 | 0,7890 |
| **Arbre de décision (seuil 0,35)** | **0,8393** | **0,7107** | 0,6605 | **0,6847** | 0,6752 |
| Forêt aléatoire (seuil 0,24) | 0,7826 | 0,5779 | 0,6556 | 0,6143 | **0,8280** |

L'arbre est retenu. C'est lui qui a le meilleur F1 sur la classe lente, la meilleure exactitude et la meilleure précision. Sur 483 291 courses de test, il reconnaît 84 302 des 127 631 courses lentes et en annonce 34 319 à tort. La régression logistique en rappelle davantage (0,7406), mais plus d'une annonce sur deux est fausse. La forêt a le meilleur AUC : elle classe mieux les courses, sans pour autant mieux décider au seuil qui maximise le F1.

**Limites.** Le seuil est réglé sur l'entraînement et le modèle est choisi sur le test : l'estimation est celle du protocole du projet, pas celle d'un troisième jeu de données. La distance archivée est traitée comme la distance connue à la commande. Les courses dont la distance a été mise à `null` par le nettoyage n'ont pas d'étiquette et sont écartées, à l'entraînement comme dans le flux.

### 7.3 Intégration et contrôle du modèle dans le flux

Le pipeline (encodage des zones, assemblage du vecteur, arbre) est dans HDFS : `hdfs://namenode:9000/projet/modeles/M6`. Il a été rechargé et appliqué à un micro-lot en Structured Streaming : 200 prédictions, puis 5 fenêtres qui retrouvent ces 200 courses. P3 a intégré ce calcul dans `erreur_du_modele` (`03_flux_indicateurs.py`). La section 8.2 présente le contrôle réalisé sur un autre échantillon.

```python
from commun import agregat_qualite_classification
return agregat_qualite_classification(courses, modele, args.watermark)
```

`courses` doit être le flux déjà nettoyé, sans watermark. La fonction pose le watermark sur `fin`, applique les mêmes variables qu'à l'entraînement et écrit `debut`, `nb_courses`, `cible_reelle_moy`, `prediction_moy` et `exactitude`. Une prédiction de 1,0 annonce une course lente. Les courses sans distance exploitable ne sont pas prédites.

---

## 8. Évaluation du pipeline

Les deux séries d’essais sont distinctes. P3 a validé la conformité des agrégats et fait un premier essai sur les retards. P5 a testé la reprise du flux, puis comparé cinq réglages du watermark. L’annexe J présente les protocoles complets, les tableaux de détail et les limites de mesure.

### 8.1 Validation de l’indicateur M6

Sur un rejeu de 1 000 messages du 1er avril, HDFS a conservé 996 courses après nettoyage, dont 988 avec une vitesse calculable. Parmi celles-ci, 107 sont lentes (10,83 %). P3 a recalculé depuis HDFS les agrégats à l’aide du référentiel des zones et les a comparés aux documents Elasticsearch. Les **39 documents et les 351 valeurs comparées concordent**, sans doublon de clé. L’essai vérifie le calcul sur cet échantillon (détails sous `resultats/validation_P3/C3/`).

### 8.2 Contrôle du modèle en continu

Sur les 988 courses évaluables du même rejeu, l’exactitude pondérée par fenêtre est de **92,31 %**. La période appartient à l’historique d’entraînement. Ce chiffre confirme que le modèle est chargé et appliqué dans le flux. Son évaluation sur une période distincte figure à la section 7.

### 8.3 Premier essai sur le watermark

P3 a soumis un même rejeu de **2 000 messages** à deux requêtes isolées, réglées à 5 et 20 minutes. La requête M6 signale **11 lignes rejetées** à 5 minutes et aucune à 20 minutes. L’état maximal passe de 24 à 33 lignes. Le compteur Spark indique des lignes rejetées par l’opérateur. L’expérience détaillée de P5 mesure aussi les écarts de comptage en courses à partir de HDFS.

### 8.4 Contrôle de bout en bout

Le programme `06_controle_pipeline.py` rapproche les comptages de Kafka, des zones HDFS et des index Elasticsearch. Le contrôle initial de P3 concerne un rejeu limité. Les essais suivants disposent de leurs propres index et, selon l’exécution, de leur propre période de comparaison. Les résultats des deux séries d’essais sont interprétés dans ces périmètres.

### 8.5 Reprise après interruption

Le 27 avril a été rejoué à une accélération de 60, avec 2 % de retards configurés. L’équipe a arrêté la requête `03` pendant **1 min 45 s** en laissant tourner le producteur, puis l’a relancée avec le même checkpoint. Sur 72 025 messages publiés, HDFS a conservé **71 808 courses nettoyées et distinctes**. Elasticsearch totalise aussi **71 808 courses** sur cette journée, avec **zéro écart**. Le checkpoint permet de reprendre le traitement des messages en attente et les identifiants stables permettent de réécrire un agrégat sous la même clé. La figure 9.4 montre le pic de latence au rattrapage.

### 8.6 Expérience approfondie M6

P5 a rejoué la même période du **29 avril, de 6 h à 10 h**, avec une graine fixe, une accélération de 120 et 20 % de retards configurés jusqu’à 30 minutes. Les cinq exécutions utilisent des checkpoints et index distincts. La référence HDFS contient **14 556 courses distinctes et nettoyées** sur la période. Les résultats proviennent de `resultats/watermark_P5.csv`.

*Tableau 8.1 — Complétude et état maximal de l’indicateur M6 selon le watermark.*

| Watermark | Courses comptées | Courses manquantes | Part manquante | État maximal M6 (lignes) |
| ---: | ---: | ---: | ---: | ---: |
| 2 min | 13 810 | 746 | 5,13 % | 20 |
| 5 min | 14 221 | 335 | 2,30 % | 20 |
| 10 min | 14 419 | 137 | 0,94 % | 30 |
| 20 min | 14 556 | 0 | 0,00 % | 30 |
| 30 min | 14 556 | 0 | 0,00 % | 40 |

**20 minutes** est le plus petit réglage testé qui atteint la référence dans cet essai. Le passage à 30 minutes conserve davantage d’état sans ajouter de course au comptage. La tolérance dépend aussi de la position de la course dans sa fenêtre de 15 minutes et de la progression du watermark entre les micro-lots. Ces résultats décrivent le rejeu testé et doivent être réévalués avec une distribution réelle des retards.

### 8.7 Latence et débit

Le contrôle de reprise couvre **634 micro-lots**. La médiane des médianes par lot est de **3,5 s** et la médiane des 95es centiles par lot de **5,7 s**. Pendant le rattrapage, Kibana montre temporairement environ **45 s** en médiane avant le retour au niveau normal. Le producteur tourne autour de **50 messages/s** sur la journée de démonstration du 27 avril. Le chargement historique sur ce PC atteint **15 185 messages/s**, mesurés côté producteur. Le chargement de P1 (section 3) correspond à une exécution différente.

### 8.8 Limites des mesures

Les essais sont effectués sur un PC et les courses sont simulées. Les statistiques de latence résument des micro-lots. Elles donnent un ordre de grandeur dans ces conditions d’exécution. Le compteur Spark de rejets peut différer du nombre de courses manquantes calculé par comparaison avec HDFS. Le périmètre temporel, le volume et la charge de la machine doivent accompagner les chiffres de chaque essai.

---

## 9. Tableau de bord (contribution de Sabra El Hajjaji)

> Les captures citées sont dans `rapport/captures/captures_kibana/` (journée du 24 avril) et `rapport/captures/captures_27avril/` (journée du 27 avril, essai de reprise). Tous les chiffres lus sur les captures proviennent de nos rejeux du 4 et du 5 décembre 2026.

### 9.1 Choix de Kibana et organisation

**Kibana à la place de Streamlit.** Le professeur a recommandé aux équipes de réaliser la visualisation avec Elasticsearch et Kibana plutôt qu'avec MongoDB et Streamlit. Notre flux (`03_flux_indicateurs.py`) écrit donc ses agrégats dans cinq index Elasticsearch (`indicateurs_15min`, `indicateur_mandat`, `erreur_modele`, `latence`, `progression`). Le tableau de bord est construit dans Kibana 8.17 avec l'éditeur Lens. Par rapport à Streamlit, Kibana apporte le rafraîchissement automatique, les filtres interactifs et le choix de la période sans code, mais le tableau de bord n'est plus un fichier Python : il est versionné sous forme d'export (`tableau/kibana/tableau_de_bord.ndjson`).

**Trois choix techniques.**

- **Des alias plutôt que des noms d'index.** Les vues de données Kibana pointent sur des alias (`vue_indicateurs_15min`, `vue_indicateur_mandat`…), pas directement sur les index. Le script `tableau/kibana/preparer_kibana.ps1` fait basculer les cinq alias en une seule requête atomique vers les données fictives de mise au point (`-Source demo`), vers les données réelles (`-Source reel`) ou vers un essai de watermark (`-Suffixe p5_wm10`). Le tableau de bord a ainsi été construit avant que le flux réel n'existe, puis branché sur les vraies données sans être modifié.
- **Des moyennes pondérées.** Une moyenne des `vitesse_moy_kmh` par fenêtre donnerait le même poids à une fenêtre de 10 courses qu'à une fenêtre de 400. Des champs calculés (*runtime fields*) définis dans les vues de données (par exemple `vitesse_x_valides = vitesse_moy_kmh × nb_vitesses_valides`) permettent de calculer la vraie moyenne : `sum(vitesse_x_valides) / sum(nb_vitesses_valides)`. Les index ne sont pas modifiés.
- **Le fuseau horaire.** Le flux écrit les dates en UTC avec fuseau explicite (`…Z`). Kibana est réglé sur `America/Toronto` (paramètre `dateFormat:tz`), de sorte que les courses s'affichent à leur heure locale.

**Deux tableaux de bord.** Les indicateurs métier sont horodatés à l'heure des courses (avril 2026), alors que la latence et la progression le sont à l'heure réelle d'écriture (décembre 2026). Une seule plage de temps ne peut pas couvrir les deux familles d'index. Nous avons donc séparé :
- **« M6 – Qualité de service »** (champ de temps `debut`), pour l'exploitant de la plateforme ;
- **« Santé du pipeline »** (champ de temps `ts`, 15 à 30 dernières minutes), pour l'équipe technique et la démonstration.

Les deux se rafraîchissent toutes les 10 secondes.

### 9.2 Les visualisations et les questions d'affaires

L'énoncé demande au moins quatre visualisations. Nous en proposons huit, réparties en onze panneaux (V1 regroupe quatre indicateurs).

| # | Visualisation | Question d'affaires | Index |
|---|---|---|---|
| V1 | Quatre indicateurs clés : courses et revenu de la dernière fenêtre, vitesse moyenne, part des courses lentes | Comment va la région en ce moment ? | `indicateurs_15min`, `indicateur_mandat` |
| V2 | Courses et revenu par fenêtre de 15 minutes (deux axes) | Comment évolue la demande dans la journée ? | `indicateurs_15min` |
| V3 | Part des courses lentes par secteur, avec la normale historique de 26,4 % | Où et quand le service ralentit-il ? | `indicateur_mandat` |
| V4 | Carte de chaleur de la vitesse moyenne pondérée, secteur × heure | Quels secteurs sont lents, à quelles heures ? | `indicateur_mandat` |
| V5 | Exactitude pondérée du modèle, taux réel et taux prédit de courses lentes | Le modèle reste-t-il fiable sur le flux ? | `erreur_modele` |
| V6 | Latence de bout en bout (médiane et 95e centile) par micro-lot | Les indicateurs arrivent-ils en quelques secondes ? | `latence` |
| V7a | Événements rejetés par le watermark, par requête | Perd-on des courses en retard ? | `progression` |
| V7b | Lignes conservées en mémoire d'état, par requête | Que coûte l'attente des retardataires ? | `progression` |

La normale de 26,4 % de V3 vient des analyses en lots : elle correspond à la part de courses lentes sur l'historique nettoyé (`resultats/modele.json`), cohérente avec la requête Spark SQL 2 de P2 (`resultats/analyse_lots.json`). Elle relie ainsi le tableau de bord en continu aux analyses sur l'historique.

### 9.3 Lecture commentée

**Indicateurs clés et demande (figures `02_kibana_tb1_v1_indicateurs_cles_et_v2.png` et `03_kibana_tb1_v2_demande_revenu.png`).** Sur la journée du vendredi 24 avril, la part des courses lentes atteint **29,85 %**, au-dessus de la normale de 26,4 %, ce qui est cohérent pour un jour de semaine (la normale inclut les fins de semaine, plus fluides). La vitesse moyenne pondérée est de **19,0 km/h**. La courbe de demande montre deux pointes, vers 07:30 et vers 17:30, à environ 1 300 courses par fenêtre de 15 minutes, et un creux vers 03:00, à moins de 200 courses. Le revenu suit la même forme que la demande. Les indicateurs « dernière fenêtre » utilisent la fonction `last_value` : pendant le flux, la dernière fenêtre est encore incomplète et sa valeur augmente à chaque micro-lot (mode de sortie `update`).

**Part des courses lentes par secteur (figure `04_kibana_tb1_v3_courses_lentes_par_secteur.png`).** C'est l'indicateur du mandat M6. Aux heures de pointe, **Ottawa-Centre et Hull dépassent 70 %** de courses lentes (jusqu'à 78 % pour Ottawa-Centre), alors que les autres secteurs restent entre 20 et 30 %. En dehors des pointes, Ottawa-Centre reste autour de 25 % et Hull autour de 18 %, tandis que les secteurs périphériques descendent sous 10 %. Une seule normale par secteur ferait donc passer chaque heure de pointe pour une anomalie : un seuil d'alerte réaliste devrait dépendre du secteur et de la période.

![Figure 9.1 — Part des courses lentes par secteur le 24 avril. Les taux montent aux heures de pointe, surtout à Ottawa-Centre et à Hull.](rapport/captures/captures_kibana/04_kibana_tb1_v3_courses_lentes_par_secteur.png)

*Figure 9.1 — Part des courses lentes par secteur le 24 avril. Les taux montent aux heures de pointe, surtout à Ottawa-Centre et à Hull.*

**Carte de chaleur (figure `05_kibana_tb1_v4_heatmap_vitesse_secteur_heure.png`).** Elle répond d'un coup d'œil à la question « où et quand ». Les deux pointes forment deux colonnes rouges (13 à 18 km/h) dans presque tous les secteurs, et **Hull et Ottawa-Centre restent orange ou rouges presque toute la journée**. La nuit, les secteurs périphériques (Aylmer, Aéroport, Buckingham-Masson) dépassent 33 km/h.


**Fiabilité du modèle sur le flux (figure `06_kibana_tb1_v5_fiabilite_modele_flux.png`).** Le taux prédit suit de près le taux réel de courses lentes, y compris pendant les pointes. L'exactitude se maintient entre environ 85 et 95 % hors pointe, mais descend vers **73-75 % aux heures de pointe**, sous l'exactitude obtenue en test (83,9 %, ligne de référence). Le modèle se trompe donc surtout quand la lenteur dépend du trafic du moment, une information qu'il ne voit pas à la prise en charge (il ne connaît que la zone, la distance, l'heure, le jour et le nombre de passagers). Ajouter un indicateur de trafic récent par secteur, calculé par le flux lui-même, serait une amélioration naturelle.


**Santé du pipeline (figures `27_08_tb2_pic_latence_rattrapage_1531.png` et `27_09_tb2_latence_stable_apres_reprise.png`).** En régime normal, la latence de bout en bout est d'environ **3,5 s en médiane et 5,5 à 6 s au 95e centile**. Pendant l'essai de reprise du 27 avril, le tableau de bord montre le pic de rattrapage après la relance de la requête (environ 45 s en médiane, puis retour à la normale en moins d'une minute), et aucun événement rejeté par le watermark de 20 minutes. La mémoire d'état de la requête du mandat reste autour de 25 lignes, avec un pic pendant le rattrapage. La courbe de demande du 27 avril (figure `27_02_v2_demande_continue_malgre_panne.png`) ne présente aucun trou pendant la panne : le tableau de bord permet de vérifier visuellement la reprise (section 8.5).

![Figure 9.4 — Pic de latence lors du rattrapage après la relance du 27 avril.](rapport/captures/captures_27avril/27_08_tb2_pic_latence_rattrapage_1531.png)

*Figure 9.4 — Pic de latence lors du rattrapage après la relance du 27 avril.*

### 9.4 Reproduire le tableau de bord

```powershell
docker compose exec spark python3 07_initialiser_elastic.py      # crée les 5 index (mapping strict)
.\tableau\kibana\preparer_kibana.ps1 -Source reel                # alias, fuseau, 5 vues de données
.\tableau\kibana\importer_kibana.ps1                             # importe les 2 tableaux de bord
```

Puis ouvrir <http://localhost:5601> › Dashboards. Le détail est dans `tableau/kibana/README_kibana.md`. Après une modification dans Kibana, `exporter_kibana.ps1` met à jour `tableau_de_bord.ndjson`.

### 9.5 Limites

- **`tableau/app.py` n'est pas complété** : le tableau de bord Streamlit est remplacé par Kibana, conformément à la recommandation du professeur. La reproductibilité passe par l'export `.ndjson` et les scripts ci-dessus.
- **Cliquer sur une valeur crée un filtre** qui s'applique à tout le tableau de bord. Pendant la démonstration, il faut éviter ces clics, ou supprimer le filtre.
- **Le réglage du fuseau** est conservé dans le volume Elasticsearch. Il est perdu après un `docker compose down -v`, mais `preparer_kibana.ps1` le rétablit.
- **Les seuils de ralentissement** ne sont pas des alertes automatiques : V3 et V4 les rendent visibles, mais aucune notification n'est envoyée. Kibana permettrait d'ajouter une règle d'alerte (par exemple, plus de 50 % de courses lentes dans un secteur pendant une fenêtre).

---

## 10. Discussion et conclusion

Les essais montrent que le pipeline peut conserver un historique exploitable, publier des mesures de qualité de service en quelques secondes sur le PC de démonstration et reprendre après une interruption de la requête d’indicateurs. Le chargement historique a donné **1 570 915 messages** archivés dans la zone brute et **1 566 127 courses** après nettoyage. Pour la journée du 27 avril, la somme des agrégats Elasticsearch et le nombre de courses distinctes dans HDFS concordent à **71 808** après la reprise. La médiane des médianes de latence par micro-lot était d’environ **3,5 s** dans ce contrôle.

L’expérience centrale du mandat illustre le compromis entre complétude et état à conserver. **20 minutes** est le plus petit watermark testé pour lequel le comptage correspond à la référence HDFS sur le rejeu de P5. À **30 minutes**, le comptage reste identique alors que Spark conserve davantage de lignes d’état. En production, ce réglage devrait être réévalué sur la distribution des retards réellement observés et sous une charge représentative.

L’arbre atteint **83,93 % d’exactitude** et un **F1 de 0,6847** pour les courses lentes sur la période de test. Les données sont simulées, et la distance archivée est utilisée comme approximation de la distance connue à la commande. Pour un usage réel, il faudrait disposer d’une distance estimée au moment de la demande et évaluer le modèle sur une période indépendante de celle qui a servi à le choisir. L’heure de pointe mérite une évaluation spécifique, car les tableaux de bord montrent une baisse de l’exactitude sur ces créneaux.

Sur une grappe réelle, séparer les ressources de Kafka, Spark, HDFS et Elasticsearch permettrait de mesurer les performances de chaque service. La partition Kafka la plus chargée reçoit **33,6 %** de l’historique avec la clé actuelle. Un essai comparatif de partitionnement mesurerait le gain de parallélisme possible et les conséquences sur le regroupement des zones. Le rejeu, les checkpoints et les identifiants stables constituent une base reproductible. Des essais de charge et de panne sur plusieurs nœuds permettraient de vérifier la robustesse au-delà de l’environnement du projet.

## Références

- Yapi, N. D. (2026). *INF6303 — Projet de session : une plateforme de VTC en temps réel*. Université du Québec en Outaouais. Énoncé et trousse de départ.
- Équipe 6 (2026). *Code et procédure de reproduction du projet M6*. `README.md`, `pipeline.ps1` et programmes du dossier `src/`.
- Équipe 6 (2026). *Résultats et preuves d’exécution*. `resultats/analyse_lots.json`, `resultats/plan_requete3.txt`, `resultats/modele.json`, `resultats/validation_P3/`, `resultats/controle_reprise_P5.json`, `resultats/watermark_P5.csv` et captures sous `rapport/captures/`.

---

## Annexes

### A. Répartition du travail — P2 : Qualité des données et analyses SQL

- Exploration de la qualité de la zone brute (`04_analyse_lots.py`, TODO 4) et règles de nettoyage (`commun.py`, TODO 1).
- Reconstruction de la zone nettoyée par rejeu de Kafka et bilan des volumes.
- Requêtes Spark SQL 2 et 3 et analyse du plan d'exécution.
- Correction du chemin de la table des zones (`ZONES_CSV`). Le chemin sans préfixe était résolu dans HDFS, puisque `fs.defaultFS` pointe vers HDFS ; le préfixe `file://` désigne désormais le disque du conteneur. Cette correction débloque aussi le programme 03.
- Rédaction des sections 4 et 6, et de la procédure de reconstruction de la zone nettoyée (README), remise à P4.

### B. Déclaration d'usage de l'IA générative (partie de P2)

| Outil | Parties concernées | Vérification |
| --- | --- | --- |
| Claude (Anthropic), assistant de programmation | Exploration préliminaire des données, code des TODO 1 et 4, requêtes 2 et 3, première version des sections 4 et 6 | Code exécuté sur l'environnement Docker du projet ; chaque chiffre vérifié dans `resultats/analyse_lots.json`, le plan et les captures ; contrôles sur la zone nettoyée (aucune valeur hors des règles, écart nul entre continu et lots) ; chaque règle et chaque ligne de code relues et comprises |

### C. Code des requêtes 2 et 3

La vue `trajets` ajoute à chaque course nettoyée sa durée (`duree_min`), sa vitesse (`vitesse_kmh`, nulle si la distance a été neutralisée), l'heure (`heure_depart`) et le jour (`jour_depart`) de la prise en charge.

**Requête 2 – Lenteur par secteur de départ et par période**

```sql
WITH t AS (
    SELECT z.secteur, t.duree_min, t.vitesse_kmh,
           CASE WHEN t.jour_depart IN (1, 7)          THEN '4. fin de semaine'
                WHEN t.heure_depart BETWEEN 7 AND 9   THEN '1. pointe du matin (7 h-10 h)'
                WHEN t.heure_depart BETWEEN 15 AND 18 THEN '2. pointe du soir (15 h-19 h)'
                ELSE '3. semaine hors pointe' END AS periode
    FROM trajets t JOIN zones z ON t.zone_depart = z.zone_id
    WHERE z.secteur NOT IN ('Inconnu', 'Hors région'))
SELECT secteur, periode, COUNT(*) AS nb_courses,
       ROUND(AVG(duree_min), 1) AS duree_moy_min,
       ROUND(AVG(vitesse_kmh), 1) AS vitesse_moy_kmh,
       ROUND(100 * AVG(CAST(vitesse_kmh < 15 AS DOUBLE)), 1) AS pct_courses_lentes
FROM t GROUP BY secteur, periode ORDER BY secteur, periode
```

**Requête 3 – Traversées interprovinciales**

```sql
WITH t AS (
    SELECT CASE WHEN zd.secteur IN ('Hull','Gatineau','Aylmer','Buckingham-Masson') THEN 'QC'
                WHEN zd.secteur LIKE 'Ottawa%' OR zd.secteur = 'Aéroport' THEN 'ON' END AS prov_dep,
           CASE WHEN za.secteur IN ('Hull','Gatineau','Aylmer','Buckingham-Masson') THEN 'QC'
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
    FROM t WHERE prov_dep IS NOT NULL AND prov_arr IS NOT NULL)
SELECT trajet, moment, COUNT(*) AS nb_courses, ROUND(AVG(distance_km), 2) AS distance_moy_km,
       ROUND(AVG(duree_min), 1) AS duree_moy_min, ROUND(AVG(vitesse_kmh), 1) AS vitesse_moy_kmh,
       ROUND(100 * AVG(CAST(vitesse_kmh < 15 AS DOUBLE)), 1) AS pct_courses_lentes
FROM typees GROUP BY trajet, moment ORDER BY trajet, moment
```

### D. Contribution de P1 et données de l’essai d’ingestion

P1 a mis en service l’ingestion et l’archivage, chargé l’historique, vérifié son volume dans HDFS et mesuré la distribution Kafka. La contribution comprend aussi le script `pipeline.ps1`, le calcul de l’indicateur M6 (TODO 2) et sa documentation pour les personnes chargées de l’intégration et du tableau de bord.

Le journal du producteur a indiqué `Terminé : 1 570 915 messages en 30.3 s (51 881 messages/s).` Le tableau 3.1 reprend le regroupement obtenu dans la console PySpark après la fin de l’archivage. Les commandes de lecture et de comptage sont les suivantes.

```python
brut = spark.read.json("hdfs://namenode:9000/projet/brute")
print(brut.count())
brut.groupBy("partition").count().orderBy("partition").show()
```

### E. Déclaration d’usage de l’IA générative (partie de P1)

| Outil | Parties concernées | Vérification |
| --- | --- | --- |
| Codex (OpenAI) | Assistance au développement du script PowerShell et de l’indicateur M6, aide au diagnostic du démarrage et à la rédaction des sections 2, 3 et 5 | Chargement historique exécuté par P1, volume et répartition contrôlés dans la console PySpark. Script contrôlé par simulations et syntaxe Python validée. P3 a validé les 39 agrégats M6 dans Elasticsearch par comparaison avec un recalcul indépendant à partir de HDFS (section 8.1). |

### F. Contribution de P3 — livrables et reproductibilité

P3 a assuré l'intégration du modèle au flux, la migration de la couche de consultation, la validation indépendante des indicateurs M6, la comparaison des watermarks et le contrôle final. Les fichiers de référence sont `src/03_flux_indicateurs.py`, `src/commun.py`, `src/06_controle_pipeline.py`, `src/07_initialiser_elastic.py`, `src/test_modele_p3.py`, `VALIDATION_Migration.md`, `README_Pour_P5.md` et les résultats de validation précités.

Commandes principales de reproduction (dans un environnement préparé, avec le topic créé et le modèle disponible dans HDFS) :

```powershell
docker compose exec spark spark-submit 02_flux_archivage.py
docker compose exec spark spark-submit 03_flux_indicateurs.py --modele
# Dans un autre terminal, après démarrage des consommateurs :
docker compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-02 --topic courses --partitions 6 --cle zone_depart --max 1000 --graine 6303
# Après stabilisation :
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-01 --nom principal
```

Les deux essais de watermark doivent être lancés dans des terminaux distincts, avant le producteur de démonstration, sur des noms d'exécution et checkpoints neufs :

```powershell
docker compose exec spark spark-submit 03_flux_indicateurs.py --depart latest --watermark "5 minutes" --nom essai_wm5
docker compose exec spark spark-submit 03_flux_indicateurs.py --depart latest --watermark "20 minutes" --nom essai_wm20
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-01 --au 2026-04-02 --topic courses --partitions 6 --cle zone_depart --acceleration 120 --retard-pct 20 --retard-max 30 --max 2000 --graine 6303
```

### G. Déclaration d'usage de l'IA générative (partie de P3)

|Outil|Parties concernées|Vérification|
|-|-|-|
|ChatGPT (OpenAI)|Assistance à l'intégration, commandes PowerShell, diagnostic et validation  de la contribution P3|Exécutions réalisées par P3 dans Docker ; résultats contrôlés à partir des sorties PowerShell, des données HDFS et des documents Elasticsearch.|


### H. Synthèse des contributions

| Rôle | Membre | Contribution au projet |
| --- | --- | --- |
| P1 | Deberne Hugo | Ingestion Kafka/HDFS, mesures de partitionnement, script PowerShell, indicateur M6, sections 2 et 3 et contribution M6 à la section 5. |
| P2 | Agouanet Franklin Platini | Diagnostic et nettoyage, rejeu, requêtes et plan SQL, sections 4 et 6. |
| P3 | Kapawa Gaston Raphaël | Modèle dans le flux, migration Elasticsearch et Kibana, validation des agrégats et premiers essais de watermark, contributions aux sections 5 et 8. |
| P4 | Kanjiep Kepgnou Mikael | Protocole d’évaluation, comparaison des modèles et livraison de l’arbre entraîné, section 7. |
| P5 | El Hajjaji Sabra | Tableaux de bord Kibana, reprise, expérience approfondie sur le watermark et vidéo de secours, contributions aux sections 8 et 9. |

### I. Assistance à l’assemblage du rapport

Codex (OpenAI) a aussi aidé à rédiger l’introduction, la discussion et la conclusion, à harmoniser les descriptions techniques et à mettre en forme le PDF. La vérification s’appuie sur l’énoncé, le code, les résultats versionnés et les captures de l’équipe.

### J. Protocoles et résultats détaillés de validation

Les sous-sections 8.1 à 8.4 sont la contribution de P3 ; les sous-sections 8.5 à 8.8 sont celles de Sabra El Hajjaji.

#### J.1 Validation des indicateurs métier (TODO 2)

Un essai historique limité à 1 000 messages du 1er avril 2026 a été exécuté avec six partitions Kafka, la clé `zone_depart` et la graine 6303. Cet échantillon est distinct du chargement historique complet présenté aux sections 3 et 4. Les quatre rejets correspondent à des durées négatives ; huit distances invalides ont été neutralisées sans supprimer les courses.

|Mesure|Résultat|
|-|-:|
|Messages produits et archivés|1 000|
|Courses nettoyées et distinctes|996|
|Taux de rejet|0,40 %|
|Vitesses valides / invalides|988 / 8|
|Courses lentes|107|
|Part des courses lentes parmi les vitesses valides|10,83 %|
|Fenêtres / secteurs représentés|5 / 10|
|Agrégats M6|39|

Les indicateurs ont été recalculés indépendamment en PowerShell à partir de la zone nettoyée HDFS et des 49 zones du référentiel `zones.csv`. Les fenêtres sont alignées sur l'heure de fin en UTC. Les neuf champs comparés sont `debut`, `fin_fenetre`, `secteur`, `nb_courses`, `nb_vitesses_valides`, `nb_courses_lentes`, `duree_moy_min`, `vitesse_moy_kmh` et `pct_courses_lentes`.

|Contrôle|Résultat|
|-|-:|
|Documents conformes|39 / 39|
|Comparaisons conformes|351 / 351|
|Divergences|0|
|Écart numérique maximal|0|
|Doublons de clés métier|0|
|Taux de conformité|100 %|

Cette concordance valide les agrégations M6 sur l'échantillon testé. Les résultats détaillés figurent dans `resultats/validation_P3/C3/`.

#### J.2 Évaluation du modèle en continu (TODO 3)

|Début de fenêtre (UTC)|Courses évaluées|Exactitude|
|-|-:|-:|
|04:00|88|90,91 %|
|04:15|260|92,31 %|
|04:30|300|92,67 %|
|04:45|325|92,62 %|
|05:00|15|86,67 %|
|**Total**|**988**|**92,31 % (pondérée)**|

La référence majoritaire, prédisant systématiquement une course non lente, atteint 89,17 % sur cet échantillon. L'essai confirme le fonctionnement du modèle dans le flux, mais ne remplace pas le test temporel de P4 (section 7) : les courses du 1er avril appartiennent à la période d'entraînement.

#### J.3 Expérimentation comparative des watermarks

Deux exécutions indépendantes, `essai_wm5` et `essai_wm20`, ont consommé simultanément le même rejeu de 2 000 messages. Les paramètres communs sont : six partitions, clé `zone_depart`, accélération 120, retard configuré à 20 %, retard maximal de 30 minutes et graine 6303. Le producteur a publié les messages en 64,3 secondes. Le pourcentage configuré ne constitue pas une mesure du retard effectivement injecté dans les 2 000 messages.

|Mesure observée|5 min|20 min|
|-|-:|-:|
|Rejets watermark — indicateurs généraux|5|0|
|Rejets watermark — indicateur M6|11|0|
|Maximum de lignes en état — M6|24|33|

Le watermark de 20 minutes est retenu : il réduit les rejets observés au prix d'un état plus important. Les rejets des requêtes ne doivent pas être additionnés comme s'il s'agissait de courses distinctes. Les résultats sont consignés dans `resultats/validation_P3/C5/`. Cette comparaison reste limitée au rejeu et aux micro-lots observés ; elle ne garantit pas l'absence de rejets pour d'autres flux.

#### J.4 Contrôle de bout en bout et limites

Le script `06_controle_pipeline.py`, adapté à Elasticsearch, a été exécuté pour l'exécution `principal` depuis le 1er avril 2026. Le résultat est conservé dans `resultats/controle.json`.

|Mesure|Résultat|
|-|-:|
|Messages présents dans Kafka (tous essais)|3 000|
|Zone brute HDFS|1 000|
|Zone nettoyée HDFS|996|
|Documents indicateurs généraux / M6|5 / 39|
|Documents qualité du modèle|5|
|Documents latence / progression|1 / 3|
|Écart entre volume nettoyé et agrégats principaux|0|
|Latence médiane observée|12,299 s|
|Latence P95 observée|12,313 s|

Les 2 000 messages supplémentaires de Kafka correspondent aux essais de watermark réalisés sans réactiver l'archivage HDFS. Ils ne font pas partie du périmètre du contrôle principal. La latence provient d'un seul micro-lot et ne représente pas une garantie de performance. La persistance des données après redémarrage des services a été constatée ; une reprise automatique complète après interruption brutale reste à démontrer. Les essais P3 ne constituent pas un test de charge sur l'historique complet. Les résultats confirment néanmoins la cohérence fonctionnelle du pipeline principal sur le périmètre testé et permettent à P5 d'exploiter les indices Elasticsearch.


### Contribution de Sabra El Hajjaji (sous-sections 8.5 à 8.8)

> Tous les chiffres de cette section proviennent de nos exécutions du 5 décembre 2026 sur le PC de démonstration (Windows 11, Docker Desktop, 16 Go alloués). Le contrôle de bout en bout est enregistré dans `resultats/controle_reprise_P5.json` ; les figures sont dans `rapport/captures/captures_27avril/`.

#### J.5 Reprise après panne

**Objectif.** Vérifier qu'un arrêt de la requête d'indicateurs (`03_flux_indicateurs.py`) en plein flux ne fait ni perdre ni compter deux fois de courses, grâce aux checkpoints de Spark Structured Streaming et à l'écriture idempotente dans Elasticsearch.

**Protocole.**

1. L'archivage (`02`) et les indicateurs (`03 --modele`) tournent ; la journée du **27 avril 2026** n'a jamais été publiée auparavant.
2. Le producteur rejoue cette journée en temps accéléré (`--acceleration 60`, une heure de courses par minute), avec 2 % de courses envoyées en retard (`--retard-pct 2`).
3. Quand le flux atteint 08:00 (heure des courses), la requête `03` est arrêtée par Ctrl+C, puis relancée **avec la même commande**, donc avec les mêmes checkpoints.
4. Le producteur n'est pas interrompu : les messages publiés pendant la panne s'accumulent dans Kafka.
5. À la fin du rejeu, `06_controle_pipeline.py --depuis 2026-04-27` compare la somme des `nb_courses` écrite dans Elasticsearch au nombre de courses distinctes de la zone nettoyée de HDFS.

**Chronologie mesurée.**

| Événement | Heure réelle | Heure des courses |
|---|---|---|
| Début du rejeu | 15:21:03 | 00:00 |
| Arrêt de `03` (panne) | 15:30:02 | ≈ 08:00 |
| Reprise de `03` (« Indicateurs en cours ») | 15:31:47 | ≈ 09:45 |
| Fin du rejeu (`Terminé`) | 15:45:25 | 23:59 |

La requête est restée arrêtée **1 min 45 s**, soit environ **1 h 45 de courses** publiées sans être traitées.

**Résultats.**

| Mesure (journée du 27 avril) | Valeur |
|---|---|
| Messages publiés par le producteur | 72 025 (en 1 452,8 s, 50 messages/s) |
| Courses dans la zone nettoyée (HDFS) | 71 808 (217 rejetées par le nettoyage, 0,3 %) |
| Courses distinctes dans la zone nettoyée | 71 808 |
| Somme des `nb_courses` dans Elasticsearch | **71 808** |
| Doublons dans la zone nettoyée | **0** |
| **Écart flux / lots** | **0** |

**Interprétation.** Malgré l'arrêt en plein flux, chaque course a été comptée **une fois et une seule**. Deux mécanismes l'expliquent :

- **Le checkpoint** (offsets Kafka déjà traités et état des agrégations fenêtrées, conservés dans HDFS). À la relance, Spark recharge l'état (messages `The state for version … doesn't exist in loadedMaps … normal for the first batch`) et reprend la lecture exactement au premier offset non traité. Rien n'est relu deux fois, rien n'est sauté.
- **L'écriture idempotente.** Chaque document Elasticsearch a un identifiant stable (début de fenêtre et clés métier) : si un micro-lot est rejoué, les documents sont remplacés et non dupliqués.

La reprise est aussi **visible dans le tableau de bord** : la courbe de demande du 27 avril ne présente aucun trou entre 08:00 et 10:00 (figure `27_02_v2_demande_continue_malgre_panne.png`). Les fenêtres publiées pendant la panne ont été remplies au rattrapage.

**Coût de la reprise.** Le rattrapage se voit sur la latence (figure `27_08_tb2_pic_latence_rattrapage_1531.png`). Juste après la relance, la latence de bout en bout monte à environ **45 s en médiane et 58 s au 95e centile** (moyennes par tranche de 30 s lues dans Kibana), parce que les premiers micro-lots traitent l'arriéré accumulé pendant la panne. En moins d'une minute, elle revient à son niveau normal (3 à 4 s). La mémoire d'état de la requête du mandat passe d'environ 25 à 42 lignes pendant le rattrapage, puis redescend.

#### J.6 Expérience approfondie M6 : choix du watermark

> Exécutions du 5 décembre 2026 sur le PC de démonstration ; contrôles 06 lancés entre 17:24 et 17:57. Les données sont dans `resultats/watermark_P5.json` et `resultats/watermark_P5.csv`. Les contrôles bruts de chaque essai sont dans `resultats/controle_p5_wm*.json`.

**Objectif.** Mesurer, pour les indicateurs M6 calculés sur des fenêtres de 15 minutes, l'effet du watermark sur deux grandeurs opposées :
- la **précision** : le nombre de courses en retard que Spark écarte et qui manquent donc dans Elasticsearch ;
- la **mémoire** : le nombre de lignes que Spark garde en état en attendant les retardataires.

Cette expérience prolonge l'essai de P3 (5 et 20 minutes, `resultats/validation_P3/C5/bilan_watermarks.csv`) avec cinq valeurs, un volume sept fois plus grand et une mesure directe des courses perdues.

**Protocole.**

1. Cinq exécutions isolées de `03_flux_indicateurs.py` : `--nom p5_wm2`, `p5_wm5`, `p5_wm10`, `p5_wm20` et `p5_wm30`, avec `--watermark` de 2, 5, 10, 20 et 30 minutes. Chaque exécution a ses propres checkpoints et ses propres index (`indicateurs_15min_p5_wmX`, `progression_p5_wmX`, etc.). Elles ne touchent pas au tableau de bord.
2. Pour chaque essai, le **même rejeu** : la plage du 29 avril 2026 de 06:00 à 10:00 (heure de fin de course), soit 16 fenêtres de 15 minutes et **14 596 messages** publiés :
   ```
   01_producteur.py --mode demo --du 2026-04-29T06:00 --au 2026-04-29T10:00 --acceleration 120 --retard-pct 20 --retard-max 30 --graine 6303
   ```
   Avec la graine fixe, ce sont les mêmes courses qui sont retardées à chaque rejeu : 2 992 courses (20,5 %), avec un retard d'au plus 30 minutes de temps d'événement. Ce sont les conditions de retard de l'essai de P3.
3. Après stabilisation, `06_controle_pipeline.py --depuis 2026-04-29 --nom p5_wmX` produit `resultats/controle_p5_wmX.json`.
4. **Référence.** On compare aux **14 556 courses distinctes** de la zone nettoyée de HDFS (40 de moins que les 14 596 publiées, écartées par le nettoyage). On n'utilise pas le champ `ecart` de 06 : la plage a été rejouée cinq fois, et la zone nettoyée en contient donc cinq copies à la fin (72 780 lignes). **Courses perdues = 14 556 − somme des `nb_courses` de `indicateurs_15min_p5_wmX`.**
5. L'état et les rejets proviennent de l'index `progression_p5_wmX` (27 ou 28 micro-lots par requête, aucun lot manquant). La latence provient de l'index `latence_p5_wmX`, résumé par 06.

**Résultats.**

| Watermark | Comptées | **Perdues** | % perdues | Rejets Spark (indicateurs / M6) | État max M6 | État moyen M6 | État max / moy. indicateurs | Latence médiane / p95 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 min | 13 810 | **746** | 5,13 % | 28 / 147 | 20 | 14,9 | 2 / 1,5 | 3 150 / 5 377 |
| 5 min | 14 221 | **335** | 2,30 % | 22 / 88 | 20 | 17,3 | 2 / 1,8 | 2 998 / 5 249 |
| 10 min | 14 419 | **137** | 0,94 % | 14 / 50 | 30 | 20,1 | 3 / 2,1 | 2 966 / 5 200 |
| 20 min | 14 556 | **0** | 0,00 % | 0 / 0 | 30 | 26,1 | 3 / 2,7 | 2 987 / 5 171 |
| 30 min | 14 556 | **0** | 0,00 % | 0 / 0 | 40 | 32,1 | 4 / 3,3 | 3 157 / 5 407 |

*Pour les 5 essais : 14 596 publiées, référence HDFS de 14 556 courses distinctes. La latence est la médiane, sur les micro-lots, des médianes et des 95es centiles par lot.*

![Courses perdues et état maximal de la requête du mandat selon le watermark](rapport/captures/watermark_P5.png)

*Figure J.1 — Courses perdues (barres, axe gauche) et état maximal de la requête du mandat (courbe, axe droit) selon le watermark.*

**Perte fenêtre par fenêtre.** On compare les `nb_courses` de chaque fenêtre à ceux de l'essai de 30 minutes, qui n'a rien perdu. Ses valeurs sont identiques à celles de l'essai de 20 minutes sur les 16 fenêtres.

| Fenêtre | 06:00 | 06:15 | 06:30 | 06:45 | 07:00 | 07:15 | 07:30 | 07:45 | 08:00 | 08:15 | 08:30 | 08:45 | 09:00 | 09:15 | 09:30 | 09:45 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Référence (30 min) | 419 | 654 | 758 | 789 | 795 | 894 | 1 067 | 1 003 | 1 179 | 1 070 | 1 031 | 1 081 | 1 073 | 1 017 | 909 | 817 |
| Perdues, 2 min | 42 | 18 | 43 | 27 | 65 | 36 | **85** | 47 | 69 | 31 | 69 | 42 | 68 | 41 | 63 | 0 |
| Perdues, 5 min | 20 | 6 | 24 | 9 | **37** | 10 | **37** | 18 | 30 | 8 | 35 | 15 | 34 | 19 | 33 | 0 |
| Perdues, 10 min | 12 | 3 | 12 | 1 | 15 | 0 | 15 | 1 | 15 | 3 | **21** | 2 | 17 | 5 | 15 | 0 |

Les fenêtres qui perdent le plus sont celles de 07:30 (85 courses à 2 minutes), 07:00, 08:00 et 08:30, à l'heure de pointe du matin. On observe deux régularités :
- **Les fenêtres qui commencent à l'heure pile ou à la demie (:00 et :30) perdent environ deux fois plus que celles de :15 et :45**, à tous les watermarks. Hypothèse non vérifiée : le watermark n'avance qu'une fois par micro-lot, soit environ 9 minutes de temps d'événement ici. Le moment où il dépasse la fin d'une fenêtre tombe donc plus ou moins tôt selon la fenêtre, et certaines fenêtres sont fermées plus vite que d'autres.
- **La dernière fenêtre (09:45) ne perd rien.** Après 10:00, aucune course plus récente n'arrive. Le watermark n'avance plus et cette fenêtre reste ouverte pour les retardataires. Ce n'est pas le cas en régime permanent.

**Interprétation.**

*Compromis entre précision et mémoire.* Passer de 2 à 20 minutes fait tomber la perte de 5,13 % à 0. En contrepartie, l'état moyen de la requête du mandat passe de 14,9 à 26,1 lignes (+75 %), et son maximum de 20 à 30 lignes. Au-delà de 20 minutes, il n'y a plus rien à gagner : l'essai de 30 minutes compte exactement les mêmes courses, mais garde en moyenne 32,1 lignes et jusqu'à 40. Le watermark de **20 minutes**, déjà retenu par défaut, est donc le plus petit des cinq essais qui ne perd aucune course dans ce rejeu. Les volumes d'état restent faibles en valeur absolue : une ligne par fenêtre ouverte et par secteur. Ils grandissent toutefois proportionnellement au nombre de fenêtres ouvertes, donc au watermark.

*Pourquoi 20 minutes suffisent alors que les retards vont jusqu'à 30 minutes.* Spark n'écarte pas une course parce qu'elle a plus de 20 minutes de retard. Il l'écarte seulement si la **fenêtre de 15 minutes à laquelle elle appartient est déjà fermée**, c'est-à-dire si la fin de cette fenêtre est antérieure au watermark (heure d'événement maximale vue − 20 min). Une course qui se termine au début de sa fenêtre bénéficie donc de presque 15 minutes de plus. La tolérance réelle se situe ainsi **entre 20 et 35 minutes** selon la position de la course dans sa fenêtre.

Cette règle n'explique pas à elle seule les zéros observés. Une course terminée en fin de fenêtre avec 21 à 30 minutes de retard devrait encore être écartée. Un deuxième effet s'ajoute : **le watermark n'est recalculé qu'à la fin de chaque micro-lot** et ne s'applique qu'au lot suivant. Avec un déclencheur de 5 secondes et une accélération de 120, un micro-lot couvre environ 9 minutes de temps d'événement (240 minutes en 27 ou 28 lots). Le watermark « en vigueur » est donc en retard de plusieurs minutes, ce qui élargit encore la tolérance. C'est sans doute pour cette raison que 20 minutes suffisent ici. Avec un temps réel non accéléré, chaque lot ne couvrirait que 5 secondes d'événements. La tolérance effective se rapprocherait alors de la règle théorique, et quelques courses pourraient être perdues à 20 minutes. Cette conséquence n'a pas été mesurée.

*La latence ne dépend pas du watermark.* La latence médiane reste entre 2 966 et 3 157 ms, et le p95 entre 5 171 et 5 407 ms, sans tendance liée au watermark. C'est attendu : en mode de sortie `update`, Spark réécrit à chaque micro-lot les fenêtres modifiées, sans attendre qu'elles soient fermées. Le watermark décide seulement **quand une fenêtre est oubliée**, pas quand elle est publiée. En mode `append`, au contraire, une fenêtre ne serait publiée qu'à sa fermeture, et la latence augmenterait d'au moins la durée du watermark.

**Limites.**

- **Un seul rejeu** de 4 heures à l'heure de pointe, avec un seul tirage de retards (graine 6303). Les écarts entre essais n'ont pas d'intervalle de confiance. Une autre plage, un autre taux de retard ou une autre accélération pourraient déplacer le seuil.
- **06 compte les doublons dans la cohérence.** Rejouer la même plage cinq fois rend son champ `ecart` faux à partir du deuxième essai (14 891, 29 249, 43 668, 58 224). Nous avons recalculé la perte à partir des courses distinctes. L'écart affiché par 06 ne doit pas être cité tel quel.
- **Les rejets de Spark sont approximatifs et sous-estiment la perte.** À 2 minutes, `numRowsDroppedByWatermark` indique 28 rejets pour la requête des indicateurs, alors que 746 courses manquent. Ce compteur porte probablement sur les lignes déjà pré-agrégées par partition, pas sur les courses. C'est d'ailleurs cohérent avec les rejets plus nombreux de la requête M6, qui groupe aussi par secteur. Il ne sert qu'à détecter des rejets, pas à les compter. Le suivi de `progression` est en outre échantillonné toutes les 30 secondes ; ici, aucun micro-lot ne manque.
- L'état est mesuré en **lignes**, pas en octets. Sur un flux plus large (49 zones au lieu de 10 secteurs, ou plusieurs jours), la différence de mémoire entre 20 et 30 minutes serait plus marquée.
- Le modèle (requête C) n'était pas activé dans ces essais : les index `erreur_modele_p5_wmX` sont vides.
- **Deux incidents d'exécution, sans effet mesuré sur les résultats.** L'essai à 5 minutes a été arrêté quelques secondes après la fin du rejeu, puis relancé depuis son checkpoint pour traiter les derniers messages. Pour l'essai à 10 minutes, la commande a été lancée deux fois : la seconde instance s'est arrêtée dès le premier micro-lot sur une erreur de checkpoint partagé (`SparkConcurrentModificationException`), sans rien écrire, et la première a traité tout le rejeu. Dans les deux cas, les comptages sont cohérents avec les autres essais (28 micro-lots, sommes par fenêtre égales au total de 06). Leçon : vérifier avec `docker compose top spark` qu'aucune instance ne tourne avant chaque essai.

**Comparaison avec l'essai de P3.**

| | P3 (`essai_wm5` / `essai_wm20`) | P5 (`p5_wm5` / `p5_wm20`) |
|---|---|---|
| Rejeu | 2 000 messages, 1er avril depuis 00:00 (nuit, faible trafic) | 14 596 messages, 29 avril 06:00-10:00 (pointe) |
| Conditions de retard | 20 %, max 30 min, graine 6303, accélération 120 | identiques |
| Rejets Spark, indicateurs | 5 / 0 | 22 / 0 |
| Rejets Spark, M6 | 11 / 0 | 88 / 0 |
| État max M6 | 24 / 33 | 20 / 30 |
| Courses perdues | non mesuré | 335 / **0** |

Les deux essais vont dans le même sens : à 5 minutes, Spark écarte des courses ; à 20 minutes, il n'en écarte aucune, et l'état maximal M6 augmente d'environ 10 lignes. L'essai de P5 apporte trois éléments :
- trois valeurs intermédiaires, qui montrent que la perte décroît progressivement (5,13 %, 2,30 %, 0,94 %) jusqu'à s'annuler entre 10 et 20 minutes ;
- la **mesure directe des courses perdues**, qui montre que les rejets de Spark les sous-estiment fortement (88 rejets M6 pour 335 courses perdues à 5 minutes) ;
- la confirmation sur un volume sept fois plus grand, aux heures de pointe, que le défaut de 20 minutes choisi par P3 est le plus petit watermark testé sans perte.

Les deux essais ne portent pas sur la même plage horaire. Leurs valeurs absolues ne sont donc pas directement comparables.

#### J.7 Latence et débit

| Mesure | Valeur | Source |
|---|---|---|
| Latence de bout en bout, médiane des médianes | **3,5 s** (3 506,5 ms) | `controle_reprise_P5.json`, 634 micro-lots |
| Latence de bout en bout, médiane des 95e centiles | **5,7 s** (5 736 ms) | idem |
| Débit de publication, chargement de l'historique | **15 185 messages/s** (1 570 915 messages en 103,5 s) | sortie de `pipeline.ps1 Charger` |
| Débit du flux en mode démonstration | 50 messages/s (`--acceleration 60`) | sortie du producteur |

La latence mesurée (heure d'écriture par Spark moins heure de publication par le producteur) répond à la question directrice : les indicateurs sont disponibles **en quelques secondes**. Elle est dominée par l'intervalle de déclenchement des micro-lots (5 s) : un message attend en moyenne la moitié de cet intervalle avant d'être traité.

**Sensibilité à la charge de la machine.** Pendant un enregistrement d'écran lancé en parallèle, certains micro-lots ont pris de 35 à 58 s au lieu de 5 s (messages `Current batch is falling behind` de Spark). Sur un seul PC, Kafka, HDFS, Elasticsearch, Kibana et deux programmes Spark se partagent le processeur : la latence dépend directement de la charge. Sur une vraie grappe, chaque service aurait ses propres ressources.

#### J.8 Limites et leçons apprises

- **Un seul essai de panne, de type « arrêt propre »** (Ctrl+C). Un arrêt brutal du conteneur Spark n'a pas été mesuré.
- **La première tentative (25 avril) n'a pas été retenue.** Interrompre le producteur par Ctrl+C dans PowerShell ne l'arrête pas dans le conteneur Docker : il a continué de publier, et la journée s'est retrouvée publiée **deux fois** (73 257 messages en trop dans Kafka). Les copies arrivant derrière le watermark expliquent les **événements rejetés** comptés par `06` (de 200 à 1 302 selon la requête, valeurs approximatives tirées des relevés de progression toutes les 30 s). C'est une illustration concrète du rôle du watermark, mais aussi une limite de l'idempotence : la zone brute conserve les doublons, que seules les analyses en lots éliminent (`dropDuplicates`).
- **Le débit de traitement de Spark** (lignes par seconde) n'est enregistré que dans l'index `progression` (`lignes_par_seconde`). Il n'a pas été agrégé ici.

### K. Captures complémentaires de Kibana

![Figure 9.2 — Vitesse moyenne par secteur et par heure le 24 avril. Les teintes rouges montrent les créneaux à faible vitesse.](rapport/captures/captures_kibana/05_kibana_tb1_v4_heatmap_vitesse_secteur_heure.png)

*Figure 9.2 — Vitesse moyenne par secteur et par heure le 24 avril. Les teintes rouges montrent les créneaux à faible vitesse.*

![Figure 9.3 — Taux réel et prédit de courses lentes et exactitude en continu. L’exactitude baisse aux heures de pointe.](rapport/captures/captures_kibana/06_kibana_tb1_v5_fiabilite_modele_flux.png)

*Figure 9.3 — Taux réel et prédit de courses lentes et exactitude en continu. L’exactitude baisse aux heures de pointe.*
