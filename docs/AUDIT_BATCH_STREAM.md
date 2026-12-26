# Gestion du temps et des doublons dans ParkSense

## Où intervient le watermark ?

Un **checkpoint** indique à Spark où reprendre après un arrêt. Un **watermark** aide Spark à décider
jusqu'à quand garder en mémoire les clés nécessaires pour traiter les événements en retard.

| Étape | Gestion du temps et des doublons | Vérification |
|---|---|---|
| Kafka → Bronze de Membre 1 | Topic, partition, offset, date d'arrivée et message brut. Checkpoint par flux et sortie Delta. Pas de filtre temporel sur le brut. | Lecture de [stream_bronze.py](../src/parksense/jobs/stream_bronze.py) |
| Bronze → Silver de Membre 1 | Micro-lots finis avec `availableNow`, contrôle qualité, détection par place et instant, quarantaine et MERGE du flux. | Lecture de [bronze_to_silver.py](../src/parksense/jobs/bronze_to_silver.py). Tests Kafka de l'équipe non relancés. |
| Archives 2019 → Silver | Batch fini, dates locales converties en UTC, contrôle des compteurs, de la clé et du calendrier avant remplacement de la table Delta. | Calendrier annuel vérifié sur Silver. |
| Silver → Gold | Recalcul intégral à partir de Silver. Une correction historique nécessite de relancer le calcul. | Les totaux sont contrôlés dans [check_archive.py](../tests/integration/check_archive.py). |
| Exemples ML | Jointure exacte à +30 min sur la même source, zone et période. Entraînement, validation, test et rejeu séparés. | [Tests de frontières](../tests/test_archive_batch.py) |
| Rejeu 2019 → variables Silver | Structured Streaming sur fichiers, déduplication par zone et instant UTC, watermark, checkpoint dédié et écriture Delta. | Test de désordre, redémarrages et comparaison sur une journée réelle. |

## Exemple avec dix minutes de tolérance

Le retard se calcule sur `observed_at` (heure de mesure). Après un lot qui atteint 10 h 20,
le watermark peut progresser à 10 h 10. Un relevé encore inédit à 10 h 15 est dans la tolérance.
Un relevé à 10 h 00 peut être ignoré. Spark avance le watermark entre les micro-lots. Au-delà
de la tolérance, le rejet n'est pas garanti pour chaque message. La vitesse de lecture ne fixe pas le délai.

La tolérance de dix minutes est une hypothèse de test, soit deux créneaux. Elle reste configurable
avec `--lateness`. Sur Kafka, mesurer le désordre observé avant de fixer une valeur durable.
Les messages complets sont émis immédiatement sans attendre dix minutes. C'est l'état de déduplication
qui expire. Si les événements cessent, le watermark n'avance plus.

Un message contient un instantané complet et immuable d'un segment. Le rejeu regroupe les places
avant envoi. Une nouvelle valeur pour une clé déjà vue ne corrige pas la première. Une correction
doit être réconciliée depuis les données conservées. Un message partiel ne doit pas être envoyé.

## Reproduire les contrôles

Après la [préparation du batch 2019](ARCHIVES.md), lancer depuis la racine

```bash
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_day 2019-12-02
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_stream 2019-12-02
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_stream 2019-12-02
docker compose run --rm --no-deps -T batch python tests/integration/check_archive_stream.py
docker compose run --rm --no-deps -T batch python -m pytest tests/test_archive_stream.py tests/test_archive_batch.py -q -p no:cacheprovider
```

Le deuxième lancement contrôle la reprise. Les six fichiers couvrent chacun quatre heures historiques
et sont traités par ordre de modification. Cette source finie utilise `availableNow`. Elle ne fixe
aucune vitesse de démonstration. Les fichiers déjà préparés restent immuables. Pour recalculer une
journée corrigée, versionner ensemble sa source, sa sortie et son checkpoint avant relance.

Le 2 décembre, les 92 016 couples segment–instant passent à 68 990 après application du minimum
de cinq places actives. Sur ces 68 990 clés, les six variables du batch et du flux concordent.
Les rejets pour retard ont été provoqués séparément dans un test contrôlé.

## Points encore ouverts

- Le flux Kafka des archives, le scoring et l'arrêt brutal du futur consommateur restent à tester.
- Les compteurs de déduplication, d'état et de retard apparaissent dans les journaux Spark.
  Il reste à les exporter vers Prometheus et à tracer les messages invalides par motif.
- La validation du calendrier garantit au moins un relevé par instant attendu pour la ville.
  Elle ne garantit pas la couverture de chaque segment. Un intervalle manquant reste inconnu.
- Chaque table Delta est validée séparément. Les jobs successifs ne constituent pas une transaction
  unique. La campagne ML ne fige pas encore la version Delta source commune à ses trois lectures.
- Un checkpoint reste lié à une requête et à son état. Ne pas le supprimer pour résoudre un retard.
  Les fichiers de rejeu doivent rester disponibles pour une reconstruction contrôlée.

Référence : [guide Structured Streaming de Spark 3.5.5](https://spark.apache.org/docs/3.5.5/structured-streaming-programming-guide.html).
