# Conformité au cahier des charges : partie Membre 3

| Exigence du cahier | Réalisation |
|---|---|
| DAG quotidien : chargement → qualité → Silver → Gold → entraînement → évaluation → promotion → dashboard | `dags/parksense.py`, `parksense_quotidien` |
| Promotion si le modèle dépasse celui en production | `jobs/daily_model.py`, même période de test pour les deux |
| MLflow : paramètres, métriques, artefacts, versions | expérience et modèle `parksense-saturation-quotidien` |
| Superset : carte, prévisions, profils horaires, dépassements par rue, tendances mensuelles | `infra/superset/bootstrap.py`, 15 graphiques |
| Cube par type de restriction, durée moyenne, dépassements, minutes de saturation, effet des jours fériés | `indicators.py`, `jobs/gold_indicators.py` |
| Grafana : débit Kafka, retard, fraîcheur, latence du scoring, zones prédites saturées | `infra/grafana/dashboards/exploitation.json` |
| Vue Gold réconciliée batch et flux | `indicators.reconcile` |
| OpenMetadata : tables, propriétaires, descriptions, lignage, étiquettes PII | `governance/catalogue.yml`, `jobs/catalogue.py` |
| Accès par rôle : analyste, data engineer, administrateur | rôles Superset reliés aux rôles PostgreSQL |
| Masquage des colonnes sensibles dans Superset | vue `silver.fines_masked`, matricule réservé à l'administrateur |
| Purge : Bronze 30 jours, Silver 12 mois, Gold sans limite | `jobs/purge.py`, DAG `parksense_purge_rgpd` |
| Droit à l'effacement : `DELETE` puis `VACUUM`, démontré | `jobs/erase_plate.py` |
| Aucune donnée individuelle dans Gold | amendes par zone, mois et heure, cellules de moins de 5 masquées |

## État des vérifications (29/12/2026, 10 jours d'historique, 20 000 amendes)

| Partie | Vérification sur les vrais services |
|---|---|
| DAG quotidien | 2 exécutions complètes dans Airflow, dont une avec Kafka arrêté : les référentiels échouent, la suite continue |
| Promotion | version 1 promue ; version 2 mesurée sur la même période, F1 égal (0,287), non promue |
| Purge | 607 225 lignes d'une journée vieillie supprimées de Bronze, Silver intact, journée jamais rechargée, flux vers Silver toujours valide |
| Droit à l'effacement | 2 plaques effacées, dont une après une interruption |
| Superset | 15 graphiques affichés ; l'analyste est refusé sur les contrôles, l'ingénieur voit des plaques tronquées |
| Grafana et Prometheus | débit, retard, fraîcheur et carte affichés ; alerte `ServiceInjoignable` déclenchée puis levée |
| OpenMetadata | 22 tables, 22 liens de lignage, propriétaires, descriptions et étiquettes PII |

**Pas encore vérifié**

- La CI modifiée n'a jamais tourné : elle se lancera au premier push.
- Le volume complet (84 jours au pas de 5 min, 1 million d'amendes) : durées et mémoire inconnues.
- NiFi et Debezium en même temps que toute la partie Membre 3.
- Les deux graphiques Grafana du scoring en continu n'ont pas été revus avec des données : lancer d'abord `archive-scoring`.
- Les quatre autres alertes : leur syntaxe est validée, leur déclenchement n'a pas été provoqué.

## Modifications dans le code des autres membres

Chacune est nécessaire à la purge ou à l'orchestration.

| Fichier | Changement | Pourquoi |
|---|---|---|
| `jobs/bronze_to_silver.py` | option `skipChangeCommits` | sans elle, la première purge de Bronze arrête le flux vers Silver |
| `jobs/load_history.py` | ignore les jours déjà purgés | ils seraient rechargés, donc en double dans Silver |
| `jobs/gold_occupation.py` (`--team`) | ne recalcule pas les mois purgés de Silver | Gold doit être conservé sans limite |
| `jobs/model_registry.py` | nom du modèle en paramètre, `log_pipeline` extrait | réutilisé par le modèle quotidien |
| `docker-compose.yml` | Airflow écrit dans `./data`, pool Spark, profil `catalogue`, service `effacement` | |

## Écarts assumés, à mentionner dans le rapport

- **Le modèle quotidien apprend sur l'historique simulé.** Ses scores montrent que la chaîne fonctionne, pas sa qualité à
  Melbourne. Tant que l'API reste gelée, les données ne changent pas : le candidat égale la production et n'est pas promu.
- **Le scoring en continu porte sur le rejeu de décembre 2019** (Membre 2). Les prévisions de Superset viennent du modèle
  quotidien, calculées après chaque passage du DAG.
- **Archives de 2019 conservées au-delà de 12 mois** : données ouvertes sans personne identifiable.
- **Grafana affiche les alertes mais n'envoie rien.** Aucun canal de notification n'est configuré.
- **Carte de Superset sans fond de carte** : il faudrait un jeton Mapbox. La version avec fond est dans Grafana.
- **OpenMetadata** démarre à part, faute de mémoire pour tout lancer ensemble sur 16 Go.
