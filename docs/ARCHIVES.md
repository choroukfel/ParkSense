# Archives historiques de Melbourne

Source sous licence CC BY, City of Melbourne Open Data, [2019](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)
et [janvier–mai 2020](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2020-jan-may/).

## Récupérer les données sur un autre PC

Depuis la racine du projet, Python seul suffit pour télécharger les deux ZIP (environ 976 Mo).
Le [script autonome](../scripts/download_melbourne.py) peut aussi être envoyé seul à un coéquipier.

```bash
python scripts/download_melbourne.py
```

Ajouter `--year 2019` pour récupérer uniquement les données utilisées pour le ML et le rejeu,
ou `--year 2020` pour la période de comparaison. Le script vérifie chaque ZIP par SHA-256,
y compris ceux déjà présents. Il conserve tout fichier existant dont l'empreinte diffère et
signale une erreur. Après une interruption, relancer la commande pour reprendre au premier ZIP manquant.
Le téléchargement ne transfère ni le modèle entraîné ni les volumes Docker.

## Convertir les deux archives en Parquet

Depuis la racine, dans un environnement Python local, installer DuckDB pour la préparation hors ligne.
Si un ZIP manque pour une conversion, le script le télécharge et le vérifie automatiquement.
Cette étape évite de charger les CSV complets en mémoire. Les traitements Spark utilisent les Parquet obtenus.

```bash
python -m pip install duckdb==2.0.1
python scripts/prepare_archives.py
```

Prévoir environ 12 Go libres pendant l'extraction. Les ZIP et Parquet restent dans `data/tmp/melbourne`,
ignoré par Git. Le script réutilise les Parquet existants et supprime uniquement ses CSV intermédiaires.
Les heures locales et les deux formats de présence sont normalisés sans joindre les identifiants actuels.

## Pipeline de Membre 2

Les commandes suivantes utilisent les événements réels de 2019. Le batch d'équipe, les sources
Kafka et les tables `silver/sensors` et `gold/occupation` restent indépendants.

```bash
python scripts/archive_counts.py
docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=4g batch python -m parksense.jobs.archive_batch
docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=4g batch python -m parksense.jobs.gold_occupation
docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=4g batch python -m parksense.jobs.profile_labels
```

DuckDB reconstruit les intervalles par jour et écrit douze fichiers mensuels dans
`data/tmp/melbourne/counts_2019`. Spark applique les règles de fuseau horaire, contrôle les 365 jours,
les décomptes et l'unicité, puis remplace la table Delta `silver/archive_2019_counts`.

| Colonne | Signification |
|---|---|
| `source` | Toujours `melbourne_archive` |
| `zone_id`, `street` | Segment historique préfixé par `archive:` et nom de rue |
| `observed_at`, `observed_local` | Instant UTC et heure murale à Melbourne |
| `hour`, `dow` | Heure locale et jour de semaine, lundi = 1 |
| `active_bays`, `occupied_bays` | Places actives et places occupées parmi elles à cet instant |
| `split` | train, validation, test ou replay selon la date locale |

La clé est le couple segment–instant. Le cube `gold/archive_2019_occupation` couvre l'année entière.
Pour chaque niveau il divise la somme des places occupées par celle des places actives. Le ML part de
Silver et garde seulement les segments avec au moins cinq places actives. Les deux instants d'un exemple
doivent appartenir à la même partition. Les dates 2020 ne servent qu'au diagnostic de dérive.

| Période | Lignes Silver | Exemples à +30 min | Part des cibles saturées |
|---|---:|---:|---:|
| Janvier–septembre | 23 626 264 | 17 276 363 | 8,953 % |
| Octobre | 2 766 780 | 2 038 173 | 8,129 % |
| Novembre | 2 732 529 | 2 025 237 | 8,959 % |
| Décembre | 2 829 213 | Réservé au rejeu | — |

Chaque niveau Gold totalise 418 123 267 observations actives, dont 195 076 343 occupées.
Ces volumes sont des relevés reconstruits à cinq minutes. Un événement source peut donc donner
plusieurs observations. Ne pas sommer les six niveaux du cube.

Après préparation du 2 décembre ci-dessous, vérifier la parité et les totaux via
`docker compose run --rm --no-deps batch python tests/integration/check_archive.py`.
Pour entraîner les trois modèles sur janvier–septembre et les comparer sur octobre,
lancer `docker compose run --rm --no-deps -e SPARK_DRIVER_MEMORY=4g batch python -m parksense.jobs.compare_models`.
Cette commande laisse novembre hors de la sélection et décembre au rejeu.

## Entraînement et test final

Le [guide de lecture](COMPRENDRE_MEMBRE2.md) explique les calculs sur un exemple. Pour reproduire le
protocole complet avec un nouvel identifiant de campagne, après publication de Silver, exécuter

```bash
docker compose run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=4g -e SPARK_CORES=4 batch python -m parksense.jobs.prepare_training riyadh-02
docker compose run --rm --no-deps -T -e SPARK_DRIVER_MEMORY=4g -e SPARK_CORES=4 batch python -m parksense.jobs.train_archive riyadh-02
```

La campagne `riyadh-01` utilise les 17 276 363 exemples de janvier à septembre. On conserve leur
fréquence en regroupant les entrées et cibles identiques (314 303 groupes). Cette représentation
réduit la mémoire nécessaire. Les arbres peuvent différer d'un apprentissage sur les lignes dépliées,
notamment parce que la forêt tire des groupes et que les seuils de coupure peuvent changer.
Pour chaque variante équilibrée, on multiplie la fréquence par un coefficient qui donne à chacune
des deux classes la moitié du poids total. Pour évaluer, seules les fréquences réelles comptent.

### Fichier utilisé chaque nuit par Airflow

`data/archive_2019/examples.parquet` contient tous les exemples regroupés des trois périodes, dans 1 Mo versionné avec le code :
aucun téléchargement n'est nécessaire pour entraîner. Le refaire après `prepare_training` :

```bash
docker compose run --rm --no-deps -u root -v ./data:/app/data batch python -m parksense.jobs.export_examples riyadh-02
```

### Choix sur octobre

On teste chaque score distinct comme seuil d'alerte sur octobre et on maximise le F1 de la classe
saturée. En cas d'égalité, on conserve le seuil le plus élevé. Les scores équilibrés ne sont pas des
probabilités calibrées de saturation.

| Modèle | Poids | F1 au seuil 0,5 | Seuil choisi | F1 après réglage |
|---|---|---:|---:|---:|
| Régression logistique | Fréquences | 46,17 % | 0,3498 | 57,40 % |
| Régression logistique | Équilibrés | 44,74 % | 0,8194 | 55,43 % |
| Random Forest | Fréquences | 55,48 % | 0,3747 | 58,49 % |
| Random Forest | Équilibrés | 47,59 % | 0,8086 | 57,90 % |
| GBT | Fréquences | 54,76 % | 0,2830 | 59,00 % |
| GBT | Équilibrés | 47,93 % | 0,7951 | 59,06 % |

### Test sur novembre

Le modèle sélectionné est rechargé depuis `/lake/silver/models_2019/riyadh-01/gbt_balanced`.
Pour reproduire la décision, utiliser `probability[1] >= 0.7951047284050488`. La colonne
`prediction` par défaut de MLlib n'applique pas ce réglage externe. Les six variables dans l'ordre,
le seuil exact et les effectifs sont conservés dans [le rapport JSON](resultats_riyadh_01.json).

| Méthode | AUC ROC | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|
| Persistance | 0,9305 | 61,58 % | 61,51 % | 61,55 % |
| GBT équilibré | 0,9406 | 59,25 % | 64,87 % | 61,93 % |

Sur 2 025 237 exemples, le GBT détecte 117 706 saturations contre 111 603 pour la persistance.
Il produit 80 967 fausses alertes contre 69 624. Son gain de F1 est de 0,39 point avant arrondi.
Les alertes portent sur des couples zone–instant espacés de cinq minutes. Plusieurs alertes peuvent
donc concerner le même épisode de saturation. Ces résultats historiques ne garantissent pas les
performances sur le flux actuel.

## Contrôle et dérive des données

Exécuter `python scripts/archive_drift.py` après la préparation.

| Indicateur | 2019 | 2020 (janvier–mai) |
|---|---:|---:|
| Événements | 42 672 743 | 14 165 825 |
| Fin antérieure ou égale au début | 21 212 | 5 767 |
| Places distinctes | 5 013 | 4 935 |
| Places avec segment identifiable | 4 973 | 4 890 |
| Segments distincts | 335 | 332 |
| Rues distinctes avec segment | 119 | 119 |

Un segment associe la rue aux deux rues transversales sans tenir compte de leur ordre. Aucune place
avec segment renseigné ne change de segment au sein d'une année. Ces zones analytiques diffèrent des
zones administratives actuelles. Quatre fins d'événement dépassent le 26 mai 2020.

La comparaison porte sur les jours 1 à 25 inclus de chaque mois, en heures locales. Les durées sont
bornées à cette fenêtre. On retire les doublons exacts, les durées non positives et les intervalles qui
se chevauchent. Chaque place doit couvrir au moins 80 % du temps chaque mois, les deux années.
On conserve 1 299 places identiques par BayId, StreetMarker et nom de rue sur les dix périodes.
Chaque place pèse autant dans la moyenne de la part du temps observé occupée.

| Mois | 2019 | 2020 | Écart 2020 − 2019 en points |
|---|---:|---:|---:|
| Janvier | 45,29 % | 45,12 % | −0,16 |
| Février | 50,59 % | 48,92 % | −1,67 |
| Mars | 51,00 % | 45,53 % | −5,46 |
| Avril | 50,61 % | 37,49 % | −13,13 |
| Mai | 49,98 % | 36,25 % | −13,73 |

Les écarts sont calculés avant arrondi. Ce groupe privilégie les capteurs bien couverts.
Le calendrier, les changements d'heure et la disponibilité des capteurs peuvent peser sur les résultats.
La baisse observée ne suffit à établir ni sa cause ni une dégradation du modèle. Pour vérifier cette
dernière, il faudra évaluer un modèle figé sur les deux périodes hors entraînement.

## Reconstruire une journée avec Spark

```bash
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_day 2019-12-02
```

Le job remplace seulement le répertoire Parquet du jour demandé sous
`/lake/landing/archive_2019/<période>/day=AAAA-MM-JJ`. Les périodes sont train (janvier à septembre),
validation (octobre), test (novembre) et replay (décembre). Construire les cibles dans chaque période
séparément afin de ne jamais utiliser un résultat futur de la période suivante.

Les instants vérifient début ≤ instant < fin. Un trou reste inconnu. Une place avec plusieurs états
distincts au même instant est écartée. Les heures locales ambiguës ou inexistantes sont ignorées.
Les intervalles de plus de sept jours sont marqués inactifs après sept jours, par convention du projet.

Le 2 décembre 2019, Spark retrouve 1 287 742 couples place–instant uniques sur 288 instants
et 320 segments. Chaque niveau Gold compte 1 287 454 relevés actifs.
Sur 67 480 exemples à 30 minutes, 4 291 sont positifs. Cette journée reste réservée à la démonstration.
Le job ne publie rien dans Kafka et ne modifie pas les tables Silver de l'équipe.
