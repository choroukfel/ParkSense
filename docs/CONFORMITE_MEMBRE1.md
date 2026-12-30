# Conformité au cahier des charges : partie Membre 1

Chaque ligne est vérifiée par `check_pipeline` (C), les tests unitaires (U) ou `tests/integration/run.sh` (I), exécutés
à chaque push par GitHub Actions.

| Exigence du cahier | Réalisation | Preuve |
|---|---|---|
| NiFi interroge l'API chaque minute, vers `parking.sensors.raw` | `jobs/deploy_nifi.py`, un message par place | CI, API réelle |
| Debezium capte insertions, modifications, suppressions | `infra/connect/debezium-fines.json` | C, I |
| Kafka Connect charge les fichiers de référence | `jobs/deploy_connectors.py`, 5 fichiers | C, I |
| Rejeu de l'historique à vitesse accélérée | `jobs/replay.py` : maximum, ×N ou temps réel | U, I |
| Débit : 6 300 messages/min, 10 fois plus en rejeu | environ 17 000 messages/s mesurés | mesure locale |
| Bronze Delta, sans perte, avec source et heure d'ingestion | `jobs/stream_bronze.py`, `jobs/load_history.py` | C |
| Reprise après panne sans perte ni doublon | checkpoint et transactions Delta | I : arrêt brutal pendant une écriture |
| Silver typée, dédupliquée, jointe aux restrictions | `silver.py` | U, C |
| Six contrôles Great Expectations à l'entrée de Silver | `quality.py` | U, I : lot cassé refusé |
| Quarantaine et rapport consultable | `quarantine_*`, http://localhost:18081 | C : anomalies injectées retrouvées à l'unité près |
| Plaques et agents pseudonymisés (SHA-256 salé) | `silver.pseudonymize` | U, C |
| Traçabilité : source et ingestion sur chaque ligne | `_source` ou `source`, `_ingested_at` | C : 13 tables |
| Accès par rôle | groupes Linux par couche, rôles PostgreSQL | I : 12 cas |
| Rétention Kafka de 7 jours | `infra/connect/create_topics.sh` | I |
| Aucun secret dans Git | `.env` généré par `scripts/init_env.py` | `.gitignore` |
| `docker compose up` lance la plateforme | profils, ou `COMPOSE_PROFILES` pour tout lancer d'un coup | CI |

## Écarts assumés, à mentionner dans le rapport

- **Historique simulé.** Le pipeline actuel génère les relevés. [L'archive 2019](ANALYTICS.md#historique-réel) est disponible séparément.
- **153 millions de relevés**, au pas de 5 minutes sur 84 jours. Une minute de pas en donnerait 5 fois plus, trop pour un portable.
- **Plaque en clair hors de Bronze.** Elle existe aussi à la source (PostgreSQL) et 7 jours dans le topic Kafka des
  amendes, ce qui est inhérent au CDC. À partir de Silver, elle n'apparaît plus jamais.
- **Doublons.** Ils sont écartés et tracés, mais ne bloquent pas un lot, contrairement aux autres règles.

## Hors de cette partie

Gold, cube, modèles et scoring (Membre 2). DAG, dashboards, OpenMetadata, purge à 30 jours et 12 mois, droit à
l'effacement (Membre 3).
