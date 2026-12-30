# Membre 2 — Occupation et prévision à 30 minutes

## Historique réel

La [Ville de Melbourne](https://data.melbourne.vic.gov.au/explore/dataset/on-street-car-parking-sensor-data-2019/)
publie un [CSV compressé](https://opendatasoft-s3.s3.amazonaws.com/downloads/archive/7pgd-bdf2.zip)
de 42,7 millions d'événements sous licence CC BY. Le compteur de l'API indique zéro pour cette fiche.
Le fichier contient notamment `BayId`, `StreetMarker`, `StreetName`, `ArrivalTime`, `DepartureTime` et `VehiclePresent`.

Contrôle exploratoire sur le premier Mio du ZIP décompressé en flux, dernière ligne incomplète exclue.
Sur 48 couples distincts place/rue, un seul identifiant figure dans `data/reference/bays.csv`.
Le numéro 5924 correspond à Pelham Street en 2019 et St Andrews Place dans le référentiel actuel.
Cet échantillon ne mesure pas la couverture globale. Éviter de joindre directement `BayId` à `kerbside_id`.
Le [traitement des archives](ARCHIVES.md) utilise ses propres segments et reste séparé des essais simulés.
Les jobs de Membre 2 utilisent 2019 par défaut. Les commandes de préparation et de vérification de
l'année réelle figurent dans ce guide. Les options ci-dessous servent aux anciens jeux de test.

## Vérifier sans démarrer Kafka

Depuis la racine du dépôt, après initialisation du fichier `.env` décrite dans le README, lancer

```bash
docker compose build batch
docker compose run --rm --no-deps batch python -m pytest tests/test_gold_occupation.py tests/test_features.py tests/test_compare_models.py -q -p no:cacheprovider
docker compose run --rm --no-deps batch python tests/integration/check_analytics.py
```

Le test crée un lake temporaire. Il simule une journée au pas de 30 minutes avec les places de Melbourne,
applique les règles de qualité aux relevés et écrit Silver puis Gold en Delta. Il utilise une grille de restrictions
vide et des modèles réduits pour vérifier les calculs. Il ne teste ni les connecteurs ni le flux en direct.

## Exploiter le lake de l'équipe

Après le batch Bronze → Silver du README, lancer

```bash
docker compose run --rm --no-deps batch python -m parksense.jobs.gold_occupation --team
docker compose run --rm --no-deps batch python -m parksense.jobs.compare_models --simulation
```

Le premier job remplace `gold/occupation` à partir de `silver/sensors`. Chaque relevé actif contribue à six lignes
agrégées (rue et zone × heure, jour et mois de Melbourne). Pour éviter de compter plusieurs fois un relevé,
choisir une source, une période et un niveau. Exemple pour les zones par jour dans Spark SQL

```sql
SELECT zone_id, local_date, occupied_readings, readings, occupancy_rate
FROM delta.`/lake/gold/occupation`
WHERE source = 'history' AND period = 'day' AND is_zone_total = 1
ORDER BY local_date, zone_id
```

Pour regrouper plusieurs lignes, calculer `sum(occupied_readings) / sum(readings)`. Une rue à 1/2 et une autre
à 1/1 donnent 2/3 pour la zone. Une zone inconnue reste visible sous NULL dans le cube, mais elle est exclue du ML.

## Comprendre la prédiction

Pour mesurer la fréquence de la classe positive sur sept jours simulés du 15 au 21 décembre 2026 UTC,
lancer `docker compose run --rm --no-deps batch python tests/integration/check_analytics.py --profile-week`.
Pour utiliser le Silver simulé, lancer `docker compose run --rm --no-deps batch python -m parksense.jobs.profile_labels --simulation`.
Chaque exemple représente une zone à un instant où la cible à 30 minutes est disponible.
Une proportion proche de 1,6 % permettrait de dépasser 98 % d'exactitude en prédisant toujours zéro,
avec un rappel nul. Il faut donc surveiller le rappel et la précision de la classe saturée.

Le second job compare trois modèles MLlib à la persistance sur les données simulées. Il affiche les métriques
sans enregistrer de modèle. Les scores ne mesurent pas les performances sur le trafic réel de Melbourne.

- À 10 h, on mesure le taux instantané et le nombre de places actives par zone. Le cube de 10 h à 11 h
  contiendrait des observations futures. On repart donc de Silver pour les variables du modèle.
- Les cycles sinus et cosinus représentent l'heure et le jour local de façon continue autour de minuit et du dimanche.
- À 10 h 30 exactement, la cible vaut 1 si le taux dépasse 90 %. Les deux relevés doivent chacun couvrir au moins
  cinq places actives. En cas de trou, on ignore cet exemple. La jointure se fait en UTC, par zone et source.
- La fonction partagée `zone_features` attend des relevés complets et dédoublonnés. En streaming, il faudra
  regrouper les fragments d'un même instant avant de l'appeler.
- En simulation, les derniers 20 % de la durée servent au test. Une cible d'entraînement doit précéder le début du test.
- La persistance prédit que la zone gardera son état. Son score pour l'AUC ROC est le taux actuel.
  Les modèles utilisent leur probabilité de saturation. Précision, rappel et F1 concernent la classe saturée.
  En l'absence de prédictions positives, la précision est fixée à zéro.
