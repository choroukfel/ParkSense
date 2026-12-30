"""Durées de conservation : ce qui est purgé, quand, et ce que cela implique pour les autres couches.

Bronze 30 jours après ingestion, Silver 12 mois, Gold sans limite (données agrégées).
"""
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import RETENTION_DAYS, table


@dataclass(frozen=True)
class Policy:
    layer: str
    name: str
    column: str                  # date ou horodatage comparé à la limite

    def cutoff(self, today: date) -> date:
        return today - timedelta(days=RETENTION_DAYS[self.layer])

    def predicate(self, today: date) -> str:
        return f"{self.column} < DATE'{self.cutoff(today)}'"


# Les archives 2019-2020 de la ville n'y figurent pas : données ouvertes, sans personne identifiable, dont la
# conservation est nécessaire pour reproduire l'entraînement du Membre 2.
POLICIES = [
    Policy("bronze", "sensors_stream", "ingest_date"),
    Policy("bronze", "fines_cdc", "ingest_date"),
    Policy("bronze", "sensors_history", "_ingested_at"),
    Policy("silver", "sensors", "event_date"),
    Policy("silver", "fines", "issued_at"),
    Policy("silver", "quarantine_sensors", "quarantined_at"),
    Policy("silver", "quarantine_fines", "quarantined_at"),
]
# bronze/reference n'est pas purgée : Silver relit la table entière à chaque passage et les référentiels ne contiennent
# aucune donnée personnelle.


def today_utc() -> date:
    return datetime.now(timezone.utc).date()


def _ledger() -> Path:
    return Path(table("bronze", "_purged_history.json"))


def purged_history_days() -> set[str]:
    """Jours d'historique déjà chargés puis purgés de Bronze."""
    return set(json.loads(_ledger().read_text())) if _ledger().exists() else set()


def remember_history_days(days: set[str]) -> None:
    """À appeler AVANT la suppression : une panne entre les deux ne doit pas provoquer de rechargement."""
    temp = _ledger().with_suffix(".tmp")
    temp.write_text(json.dumps(sorted(purged_history_days() | days)))
    temp.replace(_ledger())


def gold_floor(today: date) -> date:
    """Premier mois encore complet en Silver. Avant lui, Silver est (ou sera) purgé : Gold fait foi."""
    first = (today - timedelta(days=RETENTION_DAYS["silver"])).replace(day=1)
    return (first + timedelta(days=32)).replace(day=1)


def write_gold(spark: SparkSession, df: DataFrame, name: str, column: str, today: date | None = None) -> None:
    """Recalcule les mois encore complets en Silver et garde les mois plus anciens déjà présents en Gold."""
    path = table("gold", name)
    if not sp.exists(spark, path):
        sp.overwrite(df, path)
        return
    recent = f"{column} >= DATE'{gold_floor(today or today_utc())}'"
    df.filter(F.expr(recent)).write.format("delta").mode("overwrite").option("replaceWhere", recent).save(path)
