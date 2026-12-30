# Orchestration, restitution et gouvernance (Membre 3)

## Démarrer

```powershell
docker compose up -d                                              # socle du Membre 1
docker compose run --rm batch                                     # premier chargement, une seule fois
docker compose --profile orchestration up -d --build airflow mlflow
docker compose --profile restitution up -d --build superset kafka-exporter prometheus grafana
```

Dans [Airflow](http://localhost:18080), activer `parksense_quotidien` et `parksense_purge_rgpd` (ils sont en pause à la
création). Chacun exécute alors aussitôt sa dernière échéance, inutile de le lancer à la main. Superset est vide tant que `rafraichir_dashboard` n'a pas réussi.

## La chaîne quotidienne

```
rafraichir_referentiels → charger_historique → silver_referentiels → qualite_et_silver_{capteurs, amendes}
   → gold_cube → gold_indicateurs → rafraichir_dashboard
                                  → entrainement → evaluation → promotion → previsions → rafraichir_previsions
```

| Situation | Comportement |
|---|---|
| Internet coupé | `rafraichir_referentiels` échoue, la suite continue avec les référentiels de la veille |
| Lot refusé par Great Expectations | la tâche échoue, rien n'atteint Silver ni la suite. Lire http://localhost:18081 |
| Échec de l'entraînement | les indicateurs sont quand même publiés |
| Échec pendant la publication | l'ancienne version reste affichée : chaque table bascule en une transaction |
| Mémoire | le pool `lakehouse` n'a qu'une place : un seul job Spark à la fois, tous DAG confondus |

La nuit commence à 2 h (Casablanca), la purge à 6 h.

## Modèle quotidien et modèle des archives

| | `parksense-saturation` (Membre 2) | `parksense-saturation-quotidien` (Airflow) |
|---|---|---|
| Données | archives réelles de 2019 | les mêmes, regroupées dans `data/archive_2019/examples.parquet` |
| Entraîné | une fois, campagne `riyadh-01` | chaque nuit |
| Sert à | scoring en continu du rejeu | prévisions des tableaux de bord |

Les variables, les six variantes et les mesures sont les mêmes (code du Membre 2). Les noms sont séparés pour que la
promotion du modèle quotidien ne change pas le scoring des archives.

- **Découpage du Membre 2** : janvier à septembre pour apprendre, octobre pour choisir, novembre pour tester.
- **Seuil d'alerte** : choisi sur la validation, jamais sur le test.
- **Promotion** : le candidat et le modèle en production sont mesurés sur la même période de test. L'alias `production`
  ne change que si le F1 du candidat est strictement supérieur. Le tout premier modèle est promu d'office.
- **Fichier versionné** : 21,3 millions d'exemples réels regroupés, sans téléchargement à faire. Le refaire : voir
  [ARCHIVES.md](ARCHIVES.md) jusqu'à `prepare_training`, puis `jobs/export_examples.py`.
- **Limite 1** : l'archive ne change pas, donc chaque nuit redonne le même modèle, qui n'est pas promu une seconde fois.
- **Limite 2** : les prévisions s'appliquent à l'occupation de Silver, simulée ou rejouée. Le score mesure 2019, pas ces prévisions.

## Tableaux de bord

| Outil | Tableau | Pour qui |
|---|---|---|
| Superset | [Stationnement à Melbourne](http://localhost:18088/superset/dashboard/parksense/) : carte, prévisions, profils, saturation, dépassements, tendances, jours fériés | analyste, direction |
| Superset | [Contrôles](http://localhost:18088/superset/dashboard/parksense-controles/) : amendes pseudonymisées, plaque tronquée | data engineer |
| Grafana | [Exploitation](http://localhost:13000/d/parksense-exploitation) : débit Kafka, retard, fraîcheur, latence, qualité, alertes | exploitation |
| Grafana | [Carte des zones](http://localhost:13000/d/parksense-carte) : occupation et prévisions sur fond OpenStreetMap | mobilité |
| Grafana | [Prévisions Kafka](http://localhost:13000/d/parksense-scoring) (Membre 2) | exploitation |

Les tableaux Superset sont recréés depuis `infra/superset/bootstrap.py` à chaque démarrage : pour modifier un graphique,
l'enregistrer sous un autre nom ou changer ce fichier.

Un taux se calcule toujours par `SUM(occupied_minutes) / SUM(place_minutes)`. Les place-minutes rendent comparables
l'historique (un relevé toutes les 5 min) et le rejeu (un par minute).

**Batch et flux réconciliés** : l'historique fait foi jusqu'à son dernier relevé. Ensuite vient l'API de la ville si elle
fournit des capteurs actifs, sinon le rejeu. Jamais les deux.

## Contrôle d'accès

| Rôle | Lakehouse | PostgreSQL `serving` | Superset |
|---|---|---|---|
| Analyste | gold | `ps_analyst` : `gold` | `analyste` |
| Data engineer | silver, gold | `ps_engineer` : `gold`, `silver` (contrôles masqués) | `ingenieur` |
| Administrateur | tout | `restricted` : hash complets, agents, registre d'effacement | `admin` |

Mots de passe Superset de `analyste` et `ingenieur` : `ANALYST_PASSWORD` et `ENGINEER_PASSWORD` dans `.env`. Même depuis
SQL Lab, la connexion utilisée passe par le rôle PostgreSQL correspondant : la base refuse ce que l'interface laisserait passer.

## RGPD et loi 09-08

| Mesure | Réalisation |
|---|---|
| Pseudonymisation | SHA-256 salé à l'entrée de Silver (Membre 1) |
| Minimisation | Gold : amendes par zone, mois et heure, cellules de moins de 5 masquées |
| Conservation | `jobs/purge.py`, chaque jour : Bronze 30 jours, Silver 12 mois, Gold sans limite |
| Effacement | `jobs/erase_plate.py`, à la demande |
| Preuve | `restricted.erasure_log`, sans plaque ni hash |

Voir ce qui serait purgé, sans rien supprimer :

```powershell
docker compose run --rm batch python -m parksense.jobs.purge --dry-run
```

### Démontrer le droit à l'effacement (environ 4 minutes)

`postgres`, `kafka`, `connect` et `bronze-stream` doivent tourner, et le DAG quotidien être au repos.

```powershell
# 1. choisir une plaque
docker compose exec postgres psql -U postgres -d parking_ops -c "SELECT license_plate, count(*) FROM fines GROUP BY 1 ORDER BY 2 DESC LIMIT 3"
# 2. l'effacer : elle est demandée au clavier, pour ne pas rester dans l'historique du terminal
docker compose run --rm effacement --reference DEMANDE-001
# 3. consulter le registre
docker compose exec postgres psql -U postgres -d serving -c "SELECT * FROM restricted.erasure_log"
```

Le job finit par relire les fichiers Parquet présents sur le disque et échoue si la plaque y est encore.

### À savoir pour la soutenance

- **Pourquoi `VACUUM` ?** Un `DELETE` Delta crée une nouvelle version, l'ancien fichier garde la plaque.
- **Pourquoi un `MERGE` ?** `DELETE WHERE plaque = 'X'` inscrirait la plaque dans le journal Delta.
- **Kafka** : la suppression y est asynchrone, par compaction, et au plus tard après 7 jours.
- **Purge quotidienne** : une ligne purgée disparaît du disque au plus 7 jours après, le temps que `VACUUM` la retire.
- **Purge et recalcul** : Gold est recalculé depuis Silver, mais pas pour les mois que Silver n'a plus en entier.
- **`check_pipeline`** compare Bronze à tout l'historique généré : il signalera un écart après la première purge, au bout
  de 30 jours.
- **Sauvegardes** : le projet n'en fait pas. En production, elles entreraient dans le périmètre de l'effacement.

## Catalogue OpenMetadata

OpenMetadata et Elasticsearch prennent environ 3 Go de RAM. Sur 16 Go, arrêter d'abord ce qui n'est pas utile.

```powershell
docker compose stop nifi airflow superset
docker compose --profile catalogue up -d
```

Ouvrir http://localhost:18585 : `admin@open-metadata.org`, mot de passe `admin`, à changer à la première connexion. Après
changement, indiquer le nouveau dans `OPENMETADATA_PASSWORD` pour relancer `openmetadata-init`.

Les descriptions, propriétaires, étiquettes PII et liens de lignage sont dans `governance/catalogue.yml`. Les colonnes et
leurs types sont lus dans le lakehouse. Contrôler qu'aucune table n'est oubliée :

```powershell
docker compose run --rm batch python -m parksense.jobs.catalogue --check
```
