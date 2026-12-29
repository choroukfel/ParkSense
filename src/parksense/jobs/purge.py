"""Purge des données au-delà de leur durée de conservation, puis VACUUM des anciennes versions de fichiers.

    python -m parksense.jobs.purge [--dry-run]

Le VACUUM garde 7 jours de versions (valeur sûre de Delta avec des écritures en cours) : une ligne purgée disparaît
physiquement au plus 7 jours après. Le droit à l'effacement, lui, est immédiat : voir jobs/erase_plate.py.
"""
import argparse

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import table
from parksense.retention import POLICIES, remember_history_days, today_utc

VACUUM_HOURS = 168
GOLD_TABLES = ["occupation", "occupancy_restriction", "saturation_day", "street_day", "fines_zone_hour", "forecast"]


def purge(spark, policy, today, dry_run: bool) -> int:
    path = table(policy.layer, policy.name)
    if not sp.exists(spark, path):
        return 0
    expired = policy.predicate(today)
    old = sp.read(spark, path).filter(expired)
    n = old.count()
    if n and not dry_run:
        if policy.name == "sensors_history":
            remember_history_days({str(r[0]) for r in old.select("landing_date").distinct().collect()})
        DeltaTable.forPath(spark, path).delete(F.expr(expired))
    return n


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="compter sans supprimer")
    dry_run = ap.parse_args().dry_run
    spark, today = sp.get_spark("purge"), today_utc()
    # VACUUM découpe la liste des fichiers en autant de tâches : 10 000 par défaut, soit 40 s par table pour 3 dossiers
    spark.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", 16)
    for policy in POLICIES:
        n = purge(spark, policy, today, dry_run)
        print(f"  {policy.layer}/{policy.name:20s} avant {policy.cutoff(today)} : {n:,} lignes "
              f"{'à purger' if dry_run else 'purgées'}", flush=True)
    if not dry_run:
        for path in [table(p.layer, p.name) for p in POLICIES] + [table("gold", n) for n in GOLD_TABLES]:
            if sp.exists(spark, path):
                DeltaTable.forPath(spark, path).vacuum(VACUUM_HOURS)
    spark.stop()


if __name__ == "__main__":
    main()
