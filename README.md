# ParkSense

Plateforme décisionnelle Big Data qui prédit, 30 minutes à l'avance, les zones de stationnement saturées de Melbourne.
Projet EMSI, module Processus Décisionnel Big Data. Architecture Lambda, lakehouse Delta Lake en médaillon.

**Toutes les données sont réelles** : capteurs de Melbourne en direct et archives de 2019. Rien n'est simulé.

```mermaid
flowchart LR
  API[Capteurs de Melbourne, API] --> N[NiFi ou service capteurs] --> K[Kafka]
  REF[Places, panneaux, météo, CSV] --> C[Kafka Connect] --> K
  K --> B[Bronze] -->|Great Expectations| S[Silver] --> G[Gold]
  A[Archives réelles de 2019] --> M[MLlib et MLflow] --> G
  G --> P[PostgreSQL] --> D[Superset et Grafana]
```

Airflow enchaîne ces étapes chaque nuit. OpenMetadata décrit les tables et leur origine.

Pour la soutenance, ouvrir le [guide de démonstration Streamlit](docs/SOUTENANCE.md)
ou les [quatre graphiques Matplotlib en PDF](docs/graphiques/ParkSense.pdf).

## État du projet

| Partie | Responsable | État |
|---|---|---|
| Ingestion, Bronze, Silver, qualité, `docker-compose.yml` | Membre 1 | fait |
| [Cube Gold, variables et comparaison MLlib](docs/ANALYTICS.md) | Membre 2 | fait, y compris [registre MLflow et scoring en streaming](docs/SCORING.md) |
| [DAG Airflow, réentraînement, dashboards, catalogue, RGPD](docs/ORCHESTRATION_GOUVERNANCE.md) | Membre 3 | fait |

Pour découvrir le code de Membre 2, suivre [une zone de 10 h à 10 h 30](docs/COMPRENDRE_MEMBRE2.md),
puis consulter [les résultats de novembre 2019](docs/ARCHIVES.md#entraînement-et-test-final).

À lire avant de coder : [guide de l'équipe](docs/GUIDE_EQUIPE.md) et [contrat de données](docs/CONTRAT_DE_DONNEES.md).
Pour présenter la partie 3 : [texte de cinq minutes](docs/SOUTENANCE_MEMBRE3.md).

## Lancer en un clic (Windows)

1. Installer et ouvrir [Docker Desktop](https://www.docker.com/products/docker-desktop/). Prévoir 16 Go de RAM et 25 Go de disque libre.
2. Télécharger le ZIP du dépôt, l'extraire, puis double-cliquer sur `lancer.cmd`.
3. Attendre la fin du script, puis 15 à 20 minutes que les graphiques se remplissent. Laisser le PC branché.

Le script crée `.env` avec des mots de passe propres au poste, construit les images et démarre tout sauf NiFi et OpenMetadata.
Les capteurs réels sont lus chaque minute ; `.\lancer.cmd -AvecNiFi` confie cette lecture à NiFi. **L'historique commence au
premier lancement** : les tendances se remplissent tant que ParkSense tourne. Pour actualiser les graphiques sans attendre la
nuit, relancer `parksense_quotidien` dans Airflow. Pour arrêter : Docker Desktop, **Containers**, **Stop** sur `parksense`.

## Démarrer à la main

Prérequis : Docker Desktop, Python 3, 16 Go de RAM, environ 15 Go de disque libre.

```powershell
git clone https://github.com/choroukfel/ParkSense.git
cd ParkSense
python scripts/init_env.py        # crée .env avec des secrets aléatoires
docker compose build              # long la première fois : ~1,5 Go à télécharger
docker compose up -d              # socle : Kafka, PostgreSQL, Connect, NiFi, Bronze en continu
docker compose run --rm batch     # Bronze -> Great Expectations -> Silver
```

Si le build échoue avec `certificate verify failed`, un antivirus intercepte le HTTPS :
voir [docker/certs](docker/certs/README.md).

Pour que `docker compose up -d` lance **toute** la plateforme, Airflow, MLflow, Superset et Grafana compris, décommenter
`COMPOSE_PROFILES` dans `.env`.

| Interface | Adresse | Identifiant | Mot de passe dans `.env` |
|---|---|---|---|
| NiFi | https://localhost:18443/nifi | `parksense` | `NIFI_PASSWORD` |
| Rapport de qualité | http://localhost:18081 | | |
| MLflow (`--profile ml`) | http://localhost:15000 | | |
| Airflow (`--profile orchestration`) | http://localhost:18080 | `admin` | `AIRFLOW_ADMIN_PASSWORD` |
| Superset (`--profile restitution`) | http://localhost:18088 | `admin` | `SUPERSET_ADMIN_PASSWORD` |
| Grafana (`--profile restitution`) | http://localhost:13000 | `admin` | `GRAFANA_ADMIN_PASSWORD` |
| OpenMetadata (`--profile catalogue`) | http://localhost:18585 | `admin@open-metadata.org` | `admin`, à changer |

## Ingestion, Bronze, Silver

| Source | Chemin | Bronze |
|---|---|---|
| Capteurs de Melbourne (API, 1 relevé/min) | NiFi → `parking.sensors.raw` | `sensors_stream` |
| Places, zones, panneaux, calendrier, météo (CSV) | Kafka Connect → `parking.reference.*` | `reference` |

- **Bronze** garde le message tel que reçu, avec son topic, sa partition, son offset, sa source et son heure d'arrivée.
  Le checkpoint Spark et les transactions Delta garantissent ni perte ni doublon après un redémarrage.
- **Great Expectations** contrôle chaque lot à l'entrée de Silver : statut, coordonnées dans Melbourne, horodatage non
  futur, place connue, unicité (place, horodatage). Au-delà de 5 % de lignes en faute sur une règle (hors doublons),
  le lot entier est refusé et le job s'arrête. Après lecture du rapport, on peut l'accepter :
  `docker compose run --rm -e QUALITY_GATE=warn batch`.
- **Quarantaine** : une ligne rejetée n'est jamais perdue, elle part dans `quarantine_*` avec ses motifs, y compris un
  relevé reçu une seconde fois.
- **Silver** : types corrects, restriction en vigueur à l'heure du relevé.

### Commandes utiles

```powershell
docker compose --profile direct up -d capteurs                             # capteurs réels sans NiFi
docker compose run --rm batch python -m parksense.jobs.check_pipeline      # contrôle de bout en bout
docker compose run --rm batch python -m pytest tests -q                    # tests unitaires
docker compose run --rm batch python -m parksense.jobs.purge --dry-run     # ce que la purge supprimerait
docker compose run --rm reference                                          # rafraîchit météo et référentiels, puis les renvoie dans Kafka
bash tests/integration/run.sh                                              # tous les scénarios, panne et refus compris (Git Bash)
docker compose down                                                        # arrête, garde les données
docker compose down -v                                                     # efface aussi TOUTES les données
```

## Données

| Donnée | Source | Sert à |
|---|---|---|
| État de 6 324 places, chaque minute | API de la Ville de Melbourne | tableaux de bord, prévisions |
| 42,7 millions d'événements de 2019 | [archives de la Ville](docs/ARCHIVES.md) | entraînement, choix et test des modèles |
| Places, zones, rues, panneaux | Ville de Melbourne | restrictions, durées autorisées |
| Météo, jours fériés | Open-Meteo, État de Victoria | contexte |

Seule hypothèse : les tarifs horaires, que la Ville ne publie pas.

**Le flux public peut être gelé sans le montrer.** Le 16/12/2026, `lastupdated` était à jour alors que le dernier changement
d'état datait de 63 heures. La fraîcheur se mesure donc sur `status_timestamp`. Après 7 jours de gel, les capteurs sont
considérés comme inactifs et aucun taux n'est publié.

## Organisation du dépôt

```
docker-compose.yml        services communs, avec un profil par partie
docker/                   images (plateforme Spark, Connect, NiFi, Airflow, Superset)
infra/                    topics Kafka, bases et rôles PostgreSQL, Prometheus, Grafana
data/reference/           référentiels réels, régénérables avec le service `reference`
data/archive_2019/        exemples d'entraînement réels, 21,3 millions regroupés dans 1 Mo
src/parksense/            code Python : quality.py (règles), silver.py (transformations), jobs/ (exécutables)
dags/                     DAG Airflow : chaîne quotidienne et purge
governance/               catalogue des tables : propriétaires, description, lignage
tests/                    tests unitaires
docs/                     guide de l'équipe et contrat de données
.github/workflows/        vérification automatique de toute la chaîne à chaque push
```

## Sécurité

Secrets uniquement dans `.env`, jamais versionné. Ports liés à `127.0.0.1`. Chaque couche du lakehouse appartient à un
groupe Linux : l'administrateur (`ps_admin`) lit tout, le data engineer (`ps_engineer`) Silver et Gold, l'analyste
(`ps_analyst`) Gold seulement.

## Sources

[City of Melbourne Open Data](https://data.melbourne.vic.gov.au) (capteurs, archives 2019 et 2020, places, zones, panneaux, quartiers CLUE), licence CC BY,
[Open-Meteo](https://open-meteo.com) (météo), paquet Python `holidays` (jours fériés).
