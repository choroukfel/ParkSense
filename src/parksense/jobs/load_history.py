"""Batch : fichiers d'historique -> Bronze, tels que reçus. Incrémental : un jour déjà chargé n'est pas relu."""
from pathlib import Path

from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import LAKE, table
from parksense.retention import purged_history_days

DAYS_PER_COMMIT = 7


def main() -> None:
    spark = sp.get_spark("load-history")
    target, landing = table("bronze", "sensors_history"), Path(LAKE) / "landing" / "sensors_history"
    days = sorted(p.name.split("=")[1] for p in landing.glob("landing_date=*"))
    done = ({str(r[0]) for r in sp.read(spark, target).select("landing_date").distinct().collect()}
            if sp.exists(spark, target) else set())
    done |= purged_history_days()                # purgé après 30 jours : le recharger créerait des doublons en Silver
    todo = [d for d in days if d not in done]
    print(f"{len(days)} jours disponibles, {len(todo)} à charger")
    for i in range(0, len(todo), DAYS_PER_COMMIT):
        chunk = todo[i:i + DAYS_PER_COMMIT]
        df = (spark.read.option("basePath", str(landing)).parquet(*[f"{landing}/landing_date={d}" for d in chunk])
              .withColumn("landing_date", F.to_date("landing_date"))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source", F.lit("history_files"))
              .withColumn("_source_file", F.element_at(F.split(F.input_file_name(), "/"), -2)))
        sp.append(df, target, "landing_date")
        print(f"  {chunk[0]} -> {chunk[-1]}", flush=True)
    print(f"Bronze historique : {sp.read(spark, target).count():,} lignes")


if __name__ == "__main__":
    main()
