"""Contrôle des instantanés du rejeu avant scoring, indépendamment du transport."""
import argparse
import os
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import functions as F

from parksense.config import TZ, table
from parksense.features import features_from_counts
from parksense.jobs.archive_day import period

# Un message est un segment complet à un instant. L'émetteur doit compter les places
# avant l'envoi : un micro-lot Spark ne garantit pas que toutes les places y figurent.
SCHEMA = ("zone_id STRING, observed_at TIMESTAMP, active_bays LONG, occupied_bays LONG")


def prepare_files(spark, day, path):
    """Préparer des messages immuables depuis les places du rejeu en conservant la date de 2019."""
    if period(day) != "replay":
        raise ValueError("Seul décembre est réservé au rejeu")
    source = table("landing", f"archive_2019/replay/day={day}")
    readings = spark.read.parquet(source).filter("is_active_sensor")
    # Un message entier par segment évite de calculer le taux sur une fraction d'un micro-lot.
    messages = (readings.groupBy("zone_id", "observed_at")
                .agg(F.count("*").alias("active_bays"),
                     F.sum(F.col("is_occupied").cast("long")).alias("occupied_bays")))
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as temp:
        # Un bloc de quatre heures par micro-lot pour vérifier une journée en six étapes.
        # L'ordre de lecture de la source fichiers dépend de sa date de modification.
        block = F.floor(F.hour(F.from_utc_timestamp("observed_at", TZ)) / 4)
        messages.withColumn("block", block).coalesce(1).write.partitionBy("block").parquet(temp + "/parts")
        ready = Path(temp) / "ready"
        ready.mkdir()
        for part in sorted(Path(temp, "parts").glob("block=*/*.parquet")):
            number = int(part.parent.name.split("=")[1])
            target = ready / f"{number}.parquet"
            part.rename(target)
            stamp = datetime(day.year, day.month, day.day, 4 * number, tzinfo=timezone.utc).timestamp()
            os.utime(target, (stamp, stamp))
        if not any(ready.iterdir()):
            raise ValueError("Aucun message pour cette journée")
        # La source ne devient visible qu'une fois tous les fichiers prêts.
        ready.rename(path)


def valid_message(day):
    """Partager le filtre entre le flux de fichiers et le suivi des rejets Kafka."""
    local = F.from_utc_timestamp("observed_at", TZ)
    return F.coalesce((F.to_date(local) == F.lit(day)) & F.expr(
        "zone_id LIKE 'archive:%' AND active_bays > 0 AND occupied_bays BETWEEN 0 AND active_bays "
        "AND unix_micros(observed_at) % 300000000 = 0"), F.lit(False))


def checked_stream(events, day, lateness=10):
    """Appliquer les règles temporelles à des messages immuables du jour demandé."""
    if period(day) != "replay" or not 0 < lateness < 30:
        raise ValueError("Rejeu de décembre 2019, retard toléré entre 1 et 29 minutes")

    # Refuser une date étrangère AVANT le watermark : un message daté de 2026
    # pourrait sinon faire passer toutes les mesures de 2019 pour des retardataires.
    local = F.from_utc_timestamp("observed_at", TZ)
    valid = events.filter(valid_message(day))

    # À 10 h 20 observées, le seuil de retard vise 10 h 10 pour une tolérance de 10 min.
    # Toute la journée est datée de 2019 : l'horloge du PC et la vitesse de rejeu n'interviennent pas.
    # L'instant fait partie de la clé pour permettre à Spark de libérer les anciennes clés.
    unique = (valid.withWatermark("observed_at", f"{lateness} minutes")
              .dropDuplicates(["zone_id", "observed_at"]))

    # Aucun délai d'attente pour un instantané complet. On garde les mêmes six variables
    # que le batch et le même minimum de cinq capteurs actifs.
    rows = (unique.withColumn("source", F.lit("melbourne_archive"))
            .withColumn("observed_local", local)
            .withColumn("hour", F.hour(local))
            .withColumn("dow", (F.dayofweek(local) + 5) % 7 + 1))
    return features_from_counts(rows)


def start_replay(events, day, lateness=10):
    """Consommer les fichiers disponibles et conserver l'état entre deux exécutions."""
    name = f"archive_features_v1_{day}_{lateness}m"
    # Un checkpoint dédié suit les fichiers déjà traités, le watermark et les clés en mémoire.
    # La sortie Delta native valide chaque micro-lot. Relancer avec le même checkpoint.
    return (checked_stream(events, day, lateness).writeStream.format("delta")
            .queryName(name).outputMode("append").trigger(availableNow=True)
            .option("checkpointLocation", table("_checkpoints", name))
            .start(table("silver", name)))


if __name__ == "__main__":
    from parksense import spark as sp

    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--lateness", type=int, default=10)
    args = parser.parse_args()
    spark = sp.get_spark("archive-stream", shuffle=8)
    # Source de vérification locale. Un futur consommateur Kafka pourra appeler checked_stream
    # après décodage du même schéma. Les messages bruts restent disponibles pour l'audit.
    path = Path(table("landing", f"archive_messages/{args.day}"))
    if not path.exists():
        prepare_files(spark, args.day, path)
    events = spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).parquet(str(path))
    query = start_replay(events, args.day, args.lateness)
    query.awaitTermination()
    for batch in query.recentProgress:
        print(batch["batchId"], batch.get("eventTime"), batch["stateOperators"])
    spark.stop()
