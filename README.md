# ParkSense

Plateforme décisionnelle Big Data qui prédit, 30 minutes à l'avance, les zones de stationnement saturées de Melbourne.
Projet EMSI, module Processus Décisionnel Big Data. Architecture Lambda, lakehouse Delta Lake en médaillon.

![Architecture](docs/img/architecture.png)

Pour la soutenance, ouvrir le [guide de démonstration Streamlit](docs/SOUTENANCE.md)
ou les [quatre graphiques Matplotlib en PDF](docs/graphiques/ParkSense.pdf).

## État du projet

| Partie | Responsable | État |
|---|---|---|
| Ingestion, Bronze, Silver, qualité, `docker-compose.yml` | Membre 1 | fait |
| [Cube Gold, variables et comparaison MLlib](docs/ANALYTICS.md) | Membre 2 | fait, y compris [registre MLflow et scoring en streaming](docs/SCORING.md) |
| [DAG Airflow, réentraînement, dashboards, catalogue, RGPD](docs/ORCHESTRATION_GOUVERNANCE.md) | Membre 3 | livré, [état des vérifications](docs/CONFORMITE_MEMBRE3.md) |

Pour découvrir le code de Membre 2, suivre [une zone de 10 h à 10 h 30](docs/COMPRENDRE_MEMBRE2.md),
puis consulter [les résultats de novembre 2019](docs/ARCHIVES.md#entraînement-et-test-final).

À lire avant de coder : [guide de l'équipe](docs/GUIDE_EQUIPE.md) et [contrat de données](docs/CONTRAT_DE_DONNEES.md).
Vérification exigence par exigence : [Membre 1](docs/CONFORMITE_MEMBRE1.md), [Membre 3](docs/CONFORMITE_MEMBRE3.md).

## Lancer en un clic (Windows)

1. Installer et ouvrir [Docker Desktop](https://www.docker.com/products/docker-desktop/). Prévoir 16 Go de RAM et 25 Go de disque libre.
2. Télécharger le ZIP du dépôt, l'extraire, puis double-cliquer sur `lancer.cmd`.
3. Attendre la fin du script, puis 15 à 20 minutes que les graphiques se remplissent. Laisser le PC branché.

Le script crée `.env` avec des mots de passe propres au poste, construit les images et démarre tout sauf NiFi et OpenMetadata,
avec 14 jours de données simulées et le flux rejoué. Autres modes : `.\lancer.cmd -Complet` (84 jours) et
`.\lancer.cmd -AvecNiFi`. Pour arrêter : Docker Desktop, **Containers**, **Stop** sur `parksense`.

## Démarrer à la main

Prérequis : Docker Desktop, Python 3, 16 Go de RAM, environ 15 Go de disque libre.

```powershell
git clone https://github.com/choroukfel/ParkSense.git
cd ParkSense
python scripts/init_env.py        # crée .env avec des secrets aléatoires
docker compose build              # long la première fois : ~1,5 Go à télécharger
docker compose up -d              # socle : Kafka, PostgreSQL, Connect, NiFi, Bronze en continu, données simulées
docker compose run --rm batch     # historique -> Bronze -> Great Expectations -> Silver
```

Si le build échoue avec `certificate verify failed`, un antivirus intercepte le HTTPS :
voir [docker/certs](docker/certs/README.md).

Au volume complet (153 millions de relevés, 1 million d'amendes), le premier `batch` prend environ 25 minutes sur un
portable de 16 Go. Les suivants ne traitent que les nouveautés, en 2 à 3 minutes.

Pour que `docker compose up -d` lance **toute** la plateforme, Airflow, MLflow, Superset et Grafana compris, décommenter
`COMPOSE_PROFILES` dans `.env`.

Poste modeste ou essai rapide : dans `.env`, mettre `HISTORY_DAYS=14` et `FINES_ROWS=100000` avant le premier démarrage.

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
| Amendes (PostgreSQL) | Debezium → `parking.fines.cdc` | `fines_cdc` |
| Places, zones, panneaux, calendrier, météo (CSV) | Kafka Connect → `parking.reference.*` | `reference` |
| Historique (Parquet, un fichier par jour) | Spark batch | `sensors_history` |

- **Bronze** garde le message tel que reçu, avec son topic, sa partition, son offset, sa source et son heure d'arrivée.
  Le checkpoint Spark et les transactions Delta garantissent ni perte ni doublon après un redémarrage.
- **Great Expectations** contrôle chaque lot à l'entrée de Silver : statut, coordonnées dans Melbourne, horodatage non
  futur, place connue, unicité (place, horodatage), montant positif. Au-delà de 5 % de lignes en faute sur une règle (hors doublons),
  le lot entier est refusé et le job s'arrête. Après lecture du rapport, on peut l'accepter :
  `docker compose run --rm -e QUALITY_GATE=warn batch`.
- **Quarantaine** : une ligne rejetée n'est jamais perdue, elle part dans `quarantine_*` avec ses motifs, y compris un
  relevé reçu une seconde fois.
- **Silver** : types corrects, restriction en vigueur à l'heure du relevé, plaques et matricules pseudonymisés
  (SHA-256 salé).

### Commandes utiles

```powershell
docker compose run --rm replay                                             # secours : rejoue 75 min puis suit le temps réel
docker compose run --rm replay --minutes 120 --speed 10 --no-follow        # 2 h rejouées 10 fois plus vite
docker compose run --rm batch python -m parksense.jobs.generate_fines --live 30   # montre le CDC en direct
docker compose run --rm batch python -m parksense.jobs.check_pipeline      # contrôle de bout en bout
docker compose run --rm batch python -m pytest tests -q                    # tests unitaires
docker compose run --rm effacement                                         # droit à l'effacement : la plaque est demandée au clavier
docker compose run --rm batch python -m parksense.jobs.purge --dry-run     # ce que la purge RGPD supprimerait
docker compose run --rm reference                                          # rafraîchit météo et référentiels, puis les renvoie dans Kafka
bash tests/integration/run.sh                                              # tous les scénarios, panne et refus compris (Git Bash)
docker compose down                                                        # arrête, garde les données
docker compose down -v                                                     # efface aussi TOUTES les données
```

Pendant un rejeu, arrêter NiFi (`docker compose stop nifi`) évite de mélanger flux réel gelé et flux rejoué.

### Résultats mesurés (22/12/2026, volume complet)

| Contrôle | Résultat |
|---|---|
| Historique généré = Bronze | 153 020 784 lignes, aucune perte |
| Quarantaine = anomalies injectées | 30 576 de chaque type, 5 types sur 5 |
| Bronze après 3 arrêts brutaux en pleine écriture | 986 515 messages, 0 doublon, 0 perte |
| Silver amendes = PostgreSQL après insertions, mises à jour et suppressions | 998 099 lignes, montants identiques |
| Débit du rejeu | environ 17 000 messages/s (exigence : 1 050) |

## Données réelles et données simulées

| Réel | Simulé ou supposé |
|---|---|
| 6 324 capteurs, positions, zones, rues, panneaux et [archives 2019–2020](docs/ARCHIVES.md) traitées séparément | Historique d'occupation du batch par défaut |
| Relevés de l'API en direct | Forme des profils horaires, effets de la météo et des jours fériés |
| Entraînement et test du modèle, Airflow compris : 21,3 millions d'exemples de 2019 (`data/archive_2019/`) | Occupation affichée quand le flux est rejoué |
| Météo (Open-Meteo), jours fériés de l'État de Victoria | Amendes, plaques et agents (Faker) |
| Niveau d'occupation par zone et capteurs dormants (photo du flux) | Tarifs horaires, absents des données publiées |

Le générateur injecte un nombre connu d'anomalies : `check_pipeline` vérifie que la quarantaine retrouve
exactement les mêmes.

**Le flux public peut être gelé sans le montrer.** Le 16/12/2026, `lastupdated` était à jour alors que le dernier
changement d'état datait de 63 heures. La fraîcheur se mesure donc sur `status_timestamp`, et le rejeu sert de secours.

## Organisation du dépôt

```
docker-compose.yml        services communs, avec un profil par partie
docker/                   images (plateforme Spark, Connect, NiFi, Airflow, Superset)
infra/                    topics Kafka, Debezium, bases et rôles PostgreSQL, Prometheus, Grafana
data/reference/           référentiels réels, régénérables avec le service `reference`
src/parksense/            code Python : quality.py (règles), silver.py (transformations), jobs/ (exécutables)
dags/                     DAG Airflow : chaîne quotidienne et purge
governance/               catalogue des tables : propriétaires, PII, lignage
tests/                    tests unitaires
docs/                     guide de l'équipe et contrat de données
.github/workflows/        vérification automatique de toute la chaîne à chaque push
```

## Sécurité

Secrets uniquement dans `.env`, jamais versionné. Ports liés à `127.0.0.1`. Chaque couche du lakehouse appartient à un
groupe Linux : l'administrateur (`ps_admin`) lit tout, le data engineer (`ps_engineer`) Silver et Gold, l'analyste
(`ps_analyst`) Gold seulement.

## Sources

[City of Melbourne Open Data](https://data.melbourne.vic.gov.au) (capteurs, places, zones, panneaux, quartiers CLUE),
[Open-Meteo](https://open-meteo.com) (météo), paquet Python `holidays` (jours fériés).
