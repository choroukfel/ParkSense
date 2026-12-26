"""Reconstruit une journée locale depuis les intervalles historiques de Melbourne."""
import argparse
from datetime import date, timedelta

from pyspark.sql import Window, functions as F

from parksense.config import SENSOR_ACTIVE_DAYS, TZ, table


def snapshots(events, day):
    """Intervalles semi-ouverts, sans imputation. Session Spark en UTC."""
    start = F.lit(day.isoformat()).cast("timestamp")
    stop = F.lit((day + timedelta(days=1)).isoformat()).cast("timestamp")
    # DuckDB écrit des timestamps locaux sans fuseau. Garder l'heure murale
    # jusqu'à la conversion explicite Australia/Melbourne -> UTC.
    events = events.withColumns({c: F.col(c).cast("timestamp") for c in ("start_local", "end_local")})
    valid = events.filter(
        (F.col("start_local") < stop) & (F.col("end_local") > start)
        & (F.col("end_local") > F.col("start_local"))
        & F.expr("occupied IS NOT NULL AND bay_id IS NOT NULL AND street_id IS NOT NULL "
                 "AND cross_a IS NOT NULL AND cross_b IS NOT NULL AND street IS NOT NULL")
    )
    # Plusieurs événements peuvent tomber dans le même créneau. On ne garde
    # que les états non ambigus pour une place à l'instant exact du relevé.
    first = F.greatest(start, "start_local")
    last = F.least(stop, "end_local")
    ticks = F.sequence((F.ceil(first.cast("long") / 300) * 300).cast("long"),
                       last.cast("long") - 1, F.lit(300))
    segment = F.concat_ws(":", F.lit("archive"), "street_id",
                          F.least("cross_a", "cross_b"), F.greatest("cross_a", "cross_b"))
    observations = (valid.filter(F.ceil(first.cast("long") / 300) * 300 < last.cast("long"))
                    .select("bay_id", "street", "occupied", segment.alias("zone_id"),
                            "start_local", F.explode(ticks).alias("tick")).distinct()
                    .withColumn("n", F.count("*").over(Window.partitionBy("bay_id", "tick")))
                    .filter("n = 1")
                    .withColumn("observed_local", F.col("tick").cast("timestamp"))
                    .withColumn("observed_at", F.to_utc_timestamp("observed_local", TZ)))
    # Sans décalage UTC dans le CSV, l'heure répétée est indécidable.
    local = F.col("observed_local")
    utc = F.col("observed_at")
    hour = F.expr("INTERVAL 1 HOUR")
    return (observations.filter((F.from_utc_timestamp(utc, TZ) == local)
                                & (F.from_utc_timestamp(utc - hour, TZ) != local)
                                & (F.from_utc_timestamp(utc + hour, TZ) != local))
            .select(F.lit("melbourne_archive").alias("source"), "bay_id", "zone_id", "street",
                    "observed_at", "observed_local", F.hour(local).alias("hour"),
                    ((F.dayofweek(local) + 5) % 7 + 1).alias("dow"),
                    F.col("occupied").alias("is_occupied"),
                    (F.col("start_local") >= local - F.expr(f"INTERVAL {SENSOR_ACTIVE_DAYS} DAYS"))
                    .alias("is_active_sensor")))


def period(day):
    if day.year != 2019:
        raise ValueError("Seule l'année 2019 est prévue pour ce découpage")
    return "train" if day.month <= 9 else {10: "validation", 11: "test", 12: "replay"}[day.month]


if __name__ == "__main__":
    from parksense import spark as sp

    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    day = parser.parse_args().day
    destination = table("landing", f"archive_2019/{period(day)}/day={day}")
    spark = sp.get_spark("archive-day")
    events = spark.read.parquet("/app/data/tmp/melbourne/events_2019.parquet")
    readings = snapshots(events, day).cache()
    if readings.isEmpty():
        raise ValueError("Aucun relevé utilisable pour cette journée")
    readings.write.mode("overwrite").parquet(destination)
    print(destination, readings.count())
    spark.stop()
