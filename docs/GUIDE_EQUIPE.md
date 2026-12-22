# Guide de l'équipe

## Où travailler

| | Membre 2 : analytics et ML | Membre 3 : orchestration, restitution, gouvernance |
|---|---|---|
| Code | `src/parksense/features.py`, `src/parksense/jobs/` | `dags/`, `infra/grafana/dashboards/`, `docker/superset/` |
| Lit | `silver/*` ([contrat de données](CONTRAT_DE_DONNEES.md)), topic `parking.sensors.raw` | `gold/*`, `silver/quality_runs`, métriques Prometheus |
| Produit | `gold/*`, modèle `parksense-saturation` dans MLflow | DAG, dashboards, catalogue, purge, droit à l'effacement |
| Démarre | `docker compose --profile ml up -d` | `--profile orchestration`, `--profile restitution` |

`src/parksense/config.py` contient déjà les constantes communes : seuil de saturation (90 %), horizon (30 min),
minimum de 5 capteurs actifs par zone, noms du modèle et de l'expérience MLflow.

## Points d'attention

**Membre 2**
- L'historique est simulé. Les niveaux par zone viennent de la photo réelle des capteurs, mais la forme des profils
  horaires est une hypothèse : de bons scores montrent que la chaîne fonctionne, pas que le modèle prédirait
  Melbourne aussi bien. À écrire dans le rapport.
- Comparer les modèles à la persistance (« saturée maintenant = saturée dans 30 min »), un repère difficile à battre.
- Le scoring en streaming doit utiliser son propre checkpoint, sous `/lake/_checkpoints/`.

**Membre 3**
- Les jobs à enchaîner dans le DAG : `parksense.jobs.load_history`, `parksense.jobs.bronze_to_silver`
  (code retour non nul si Great Expectations refuse le lot), puis ceux du Membre 2.
- Prévoir dans le DAG un rafraîchissement de la météo (service `reference`), sinon elle s'arrête 2 jours après le dernier.
- Ne pas lancer `stream_bronze --once` pendant que le service `bronze-stream` tourne : ils partagent le même checkpoint.
- Base `serving` : schémas `gold`, `silver`, `restricted` et rôles `ps_analyst`, `ps_engineer` déjà créés avec leurs droits.
- Métriques exposées sur `bronze-stream:9108` : `parksense_bronze_rows_total`, `parksense_bronze_lag_messages`,
  `parksense_bronze_last_batch_timestamp_seconds`, `parksense_sensor_last_status_change_timestamp_seconds`.
- La plaque en clair existe dans PostgreSQL, dans le topic `parking.fines.cdc` (compacté, 7 jours) et dans
  `bronze/fines_cdc`. Le droit à l'effacement doit traiter les trois, plus `silver/fines` et
  `silver/quarantine_fines` par le hash, puis un VACUUM.
- Perdre `PII_SALT` empêche de retrouver une plaque dans Silver, donc de l'effacer.

## Travailler à trois

1. `git checkout -b membre2/features` (ou `membre3/dag`...), jamais directement sur `main`.
2. `docker compose run --rm batch python -m pytest tests -q` avant de pousser.
3. Ouvrir une pull request, relue par un autre membre.
4. `docker-compose.yml` est commun : prévenir avant de modifier un service existant.
5. Ne jamais versionner `.env`. Chacun génère le sien avec `python scripts/init_env.py`.
