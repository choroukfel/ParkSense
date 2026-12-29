# Du modèle MLflow aux alertes de stationnement

Le rejeu utilise un instantané complet par segment toutes les cinq minutes, issu des
[archives réelles](ARCHIVES.md). Le producteur rejoue les observations dans l'ordre sur une
partition Kafka dédiée. Le simulateur et les topics de l'équipe restent indépendants.

## Résultat contrôlé le 2 décembre 2019, heure de Melbourne

La session `demo` a livré 92 016 messages. Spark a écarté 23 026 segments-instants
avec moins de cinq places actives. Le GBT équilibré v1 a produit 68 990 scores et
4 693 alertes. Le consommateur a été tué pendant le deuxième lot, avant validation.
La reprise avec le même checkpoint a donné 68 990 clés uniques et autant d'offsets uniques.
Le contrôle indépendant compare dans les deux sens les sorties Gold et le calcul
sur Silver avec le modèle d'origine. Il vérifie la fidélité du déploiement.
Pour juger la qualité prédictive, consulter [les mesures sur novembre](SOUTENANCE.md).

## Préparer la démonstration dans PowerShell

Depuis la racine du dépôt, utiliser l'image du projet et conserver le volume Docker
`/lake` contenant les décomptes Silver, le modèle et les rapports results.json et drift.json
de riyadh-01. Un clone Git seul ne contient pas ces données.

```powershell
docker compose --profile ml up -d --wait kafka mlflow
docker compose run --rm --no-deps -T batch python -m parksense.jobs.model_registry riyadh-01
```

Le job importe les résultats existants dans [MLflow](http://127.0.0.1:15000/).
Il recharge le pipeline Spark et vérifie les 1 848 scores de référence avant d'attribuer
l'alias production à parksense-saturation. Le seuil validé en octobre est dans contract.json.
Chaque session conserve sa version même si cet alias change.

Le 2 décembre est déjà préparé sur cette machine. Pour un autre jour de décembre 2019,
adapter la date puis lancer les deux jobs de préparation une seule fois.

```powershell
$env:REPLAY_DAY = "2019-12-02"
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_day $env:REPLAY_DAY
docker compose run --rm --no-deps -T batch python -m parksense.jobs.archive_stream $env:REPLAY_DAY
```

## Rejouer une journée

Choisir une nouvelle session pour chaque nouvelle démonstration. Garder la même session
pour reprendre après une panne sans republier la journée. Le topic est conservé sept jours.

```powershell
$env:REPLAY_DAY = "2019-12-02"
$env:REPLAY_SESSION = "soutenance01"
docker compose --profile scoring up -d archive-scoring
docker compose --profile restitution up -d prometheus grafana
docker compose run --rm --no-deps -T batch python -m parksense.jobs.kafka_replay $env:REPLAY_DAY --session $env:REPLAY_SESSION --speed 0
docker compose logs -f archive-scoring
```

Avec speed 0 le producteur envoie sans pause. À 60×, une journée dure environ 24 minutes.
À 360× elle dure environ quatre minutes. Spark traite jusqu'à 20 000 messages par lot.
Une fois le producteur terminé et le dernier offset traité, quitter les logs avec Ctrl+C puis vérifier.

```powershell
docker compose run --rm --no-deps -T batch python tests/integration/check_kafka_predictions.py --day $env:REPLAY_DAY --session $env:REPLAY_SESSION
```

Dans [Streamlit](http://127.0.0.1:8501/), ouvrir Flux Kafka et cliquer sur Actualiser.
[Grafana](http://127.0.0.1:13000/d/parksense-scoring) suit les jauges du dernier lot non vide.
Le retard à la mesure est la différence entre la fin Kafka et la fin du lot, −1 si indisponible.
L'âge des messages inclut le temps passé dans Kafka, qui peut atteindre plusieurs minutes
quand on envoie toute la journée d'un coup. Le watermark utilise les dates des observations.
La tolérance de dix minutes couvre deux intervalles. Aucun rejet tardif sur ce rejeu ordonné.
Revoir cette valeur avec des relevés désordonnés avant un déploiement terrain.

## Contrat Gold pour le Membre 3

Lire la table Delta en filtrant la journée et la session pour éviter de mélanger les démos.
La clé dans ce périmètre est le couple zone_id et observed_at.

```sql
SELECT zone_id, observed_at, observed_local, target_at, active_bays, occupied_bays,
       occupancy_rate, score, threshold, alert, model_version, run_id,
       topic, partition, offset, kafka_at, processed_at
FROM delta.`/lake/gold/archive_predictions`
WHERE replay_day = DATE '2019-12-02' AND session = 'demo'
ORDER BY observed_at, zone_id LIMIT 20
```

Utiliser une session Spark en UTC. observed_local donne l'heure murale de Melbourne.
target_at vaut observed_at + 30 minutes. Le score de classe 1 déclenche une alerte
à partir de 0,7951047284050488 pour la v1. Les champs Kafka permettent de retrouver
le message et les deux dernières dates servent au suivi du traitement.
