# Contrat de données : ce que la partie ingestion fournit

Les Membres 2 et 3 peuvent s'appuyer sur ces tables et ces topics. Un changement de colonne se discute dans une
pull request avant d'être fusionné. Tous les horodatages sont en UTC, sauf `observed_local` (heure de Melbourne).

## Topics Kafka

| Topic | Contenu | Producteur | Partitions |
|---|---|---|---|
| `parking.sensors.raw` | un message JSON par place et par relevé, clé = `kerbsideid` | NiFi ou rejeu | 4 |
| `parking.fines.cdc` | enveloppe Debezium (`before`, `after`, `op`), clé = `fine_id` | Debezium | 2 |
| `parking.reference.{bays,zones,restrictions,calendar,weather}` | lignes CSV | Kafka Connect | 1 |

Message de `parking.sensors.raw` :

```json
{"lastupdated":"2026-12-22T10:33:00+00:00","status_timestamp":"2026-12-22T10:27:12+00:00","zone_number":7084,
 "status_description":"Present","kerbsideid":"8735","location":{"lon":144.9612,"lat":-37.8022},
 "observed_at":"2026-12-22T10:33:00+00:00","source":"replay"}
```

`source` vaut `melbourne_api` (NiFi) ou `replay`. **`status_timestamp` est le seul indicateur fiable de fraîcheur** :
`lastupdated` continue d'avancer même quand le flux de la ville est gelé.

## Silver (`/lake/silver/<table>`, format Delta)

### Archives 2019 de Membre 2

Le [contrat historique](ARCHIVES.md#pipeline-de-membre-2) décrit `silver/archive_2019_counts`
et `gold/archive_2019_occupation`. La clé géographique historique est un segment textuel
préfixé par `archive:`. Aucune jointure directe avec les identifiants courants de la ville.

### `sensors` : un état de place par relevé, partitionnée par `event_date`

| Colonne | Type | Sens |
|---|---|---|
| `kerbside_id` | int | identifiant de la place |
| `zone_id` | int | zone de stationnement ; NULL si la ville ne l'a pas renseignée |
| `street` | string | rue |
| `observed_at` | timestamp | moment du relevé, UTC. Clé unique avec `kerbside_id` |
| `observed_local`, `dow`, `hour` | | heure de Melbourne, jour (1 = lundi), heure |
| `is_occupied` | boolean | place occupée |
| `status_since` | timestamp | début de l'état actuel. Donne les durées de stationnement exactes |
| `is_active_sensor` | boolean | faux si aucun changement d'état depuis 7 jours |
| `restriction_type` | string | `payant`, `gratuit_limite`, `livraison`, `pmr`, `autre`, `aucune` à cette heure-là |
| `max_stay_minutes` | int | durée maximale en vigueur (480 = pas de limite) |
| `source` | string | `history`, `replay` ou `melbourne_api` |
| `_ingested_at` | timestamp | arrivée en Bronze |

**Règle à respecter partout** : filtrer `is_active_sensor` avant de calculer un taux d'occupation. Près de la moitié
des capteurs de la ville sont dormants (3 010 sur 6 324) ; les compter fausserait les taux.

Conséquence du gel du flux public (dernier changement le 14/12/2026) : plus de 7 jours après, **tous** les relevés de
`source = 'melbourne_api'` sont inactifs. Aucun taux ni aucune prévision ne doit en sortir : utiliser le rejeu.

### `fines` : dernier état valide de chaque amende

`fine_id`, `plate_hash`, `officer_hash`, `kerbside_id`, `zone_id`, `street`, `issued_at`, `offence`, `amount_aud`,
`lsn`, `_source`, `_ingested_at`. Les mises à jour et suppressions de PostgreSQL sont appliquées.
`plate_hash` et `officer_hash` restent des **données personnelles pseudonymisées** : pas de publication ligne à ligne en Gold.

### Référentiels

| Table | Clé | Colonnes utiles |
|---|---|---|
| `dim_bay` | `kerbside_id` | `lat`, `lon`, `zone_id`, `street` |
| `dim_zone` | `zone_id` | `street`, `area` (quartier), `lat`, `lon`, `bay_count`, `km_to_cbd` |
| `dim_restriction` | zone + plage | règles telles qu'affichées sur les panneaux |
| `dim_zone_restriction_hour` (calculée) | `zone_id`, `dow`, `hour` | `restriction_code`, `restriction_type`, `max_stay_minutes`, `tariff_aud_h` |
| `dim_calendar` | `date` (locale) | `is_holiday`, `holiday_name`, `event` |
| `dim_weather` | `hour_utc` | `temperature_c`, `rain_mm` (prévisions à 2 jours incluses) |

Ces tables portent aussi `_source` et `_ingested_at`. La météo n'est connue que 2 jours à l'avance :
`docker compose run --rm reference` la rafraîchit, puis `bronze_to_silver references` met Silver à jour.

### Qualité

- `quarantine_sensors`, `quarantine_fines` : lignes rejetées, avec `reject_reasons` (liste) et `batch`.
  Le motif `deja_en_silver` désigne un relevé reçu une seconde fois dans un lot ultérieur : la première version fait foi.
- `quality_runs` : une ligne par lot contrôlé (`total`, `valid`, `rejected`, `reasons`, `gate_passed`).

## Gold (`/lake/gold/<table>`) et base de service

Contenu de chaque table : [catalogue](../governance/catalogue.yml). Colonnes publiées dans PostgreSQL :
[gold.sql](../infra/postgres/serving/gold.sql). Les tableaux de bord lisent PostgreSQL, jamais Delta directement.
Une nouvelle table Gold doit être ajoutée au catalogue, sinon `catalogue --check` échoue.

## Lire une table

```python
from parksense import spark as sp
from parksense.config import table

spark = sp.get_spark("mon-job")
capteurs = sp.read(spark, table("silver", "sensors")).filter("is_active_sensor")
```
