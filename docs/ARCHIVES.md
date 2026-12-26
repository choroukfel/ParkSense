# Archives historiques de Melbourne

Source sous licence CC BY, City of Melbourne Open Data, [2019](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)
et [janvier–mai 2020](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2020-jan-may/).

Depuis la racine, dans un environnement Python local, installer DuckDB pour la préparation hors ligne.
Cette étape évite de charger les CSV complets en mémoire. Les traitements Spark utilisent les Parquet obtenus.

```bash
python -m pip install duckdb==2.0.1
python scripts/prepare_archives.py
```

Prévoir environ 12 Go libres pendant l'extraction. Les ZIP et Parquet restent dans `data/tmp/melbourne`,
ignoré par Git. Le script réutilise les Parquet existants et supprime uniquement ses CSV intermédiaires.
Les heures locales et les deux formats de présence sont normalisés sans joindre les identifiants actuels.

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

Le 2 décembre 2019, Spark retrouve 1 288 215 couples place–instant uniques sur 288 instants,
4 558 places et 320 segments. Chaque niveau Gold compte 1 287 927 relevés actifs.
Sur 67 480 exemples à 30 minutes, 4 291 sont positifs. Cette journée reste réservée à la démonstration.
Le job ne publie rien dans Kafka et ne modifie pas les tables Silver de l'équipe.
