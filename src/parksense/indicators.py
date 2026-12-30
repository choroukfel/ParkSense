"""Indicateurs de décision calculés sur Silver, sans entrée-sortie : testables sur quelques lignes.

Ils complètent le cube d'occupation du Membre 2 : durées, dépassements, minutes de saturation, type de restriction.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from parksense.config import DEFAULT_MAX_STAY, MIN_BAYS_PER_ZONE, SATURATION_THRESHOLD

LIVE = "melbourne_api"           # seule source publiée : un relevé réel par minute


def published(sensors: DataFrame) -> DataFrame:
    """Relevés qui comptent dans les tableaux de bord : capteurs actifs, zone connue, API de la ville."""
    return sensors.filter(F.col("is_active_sensor") & F.col("zone_id").isNotNull() & (F.col("source") == LIVE))


def published_cube(cube: DataFrame) -> DataFrame:
    """Totaux horaires par zone. Un relevé par minute : le nombre de relevés est un nombre de place-minutes."""
    return (cube.filter(F.col("source") == LIVE).filter("period = 'hour' AND is_zone_total = 1 AND zone_id IS NOT NULL")
            .select("zone_id", "local_date", "hour", "source", F.col("readings").alias("place_minutes"),
                    F.col("occupied_readings").alias("occupied_minutes")))


def occupancy_by_restriction(sensors: DataFrame) -> DataFrame:
    """Cube zone x heure x jour de semaine x type de restriction x mois."""
    return (sensors
            .groupBy("zone_id", F.trunc("observed_local", "MM").alias("month_start"), "dow", "hour", "restriction_type")
            .agg(F.count("*").alias("place_minutes"),
                 F.sum(F.col("is_occupied").cast("int")).cast("long").alias("occupied_minutes")))


def saturation_by_day(sensors: DataFrame) -> DataFrame:
    """Minutes de saturation par zone et par jour, sur les zones d'au moins 5 capteurs actifs."""
    instants = (sensors.groupBy("source", "zone_id", F.to_date("observed_local").alias("local_date"), "observed_at")
                .agg(F.count("*").alias("bays"), F.avg(F.col("is_occupied").cast("int")).alias("rate"))
                .filter(F.col("bays") >= MIN_BAYS_PER_ZONE))
    return (instants.groupBy("zone_id", "local_date")
            .agg(F.sum((F.col("rate") > SATURATION_THRESHOLD).cast("int")).cast("long").alias("saturated_minutes"),
                 F.count("*").alias("observed_minutes"), F.max("rate").alias("peak_rate")))


def stays_by_street(sensors: DataFrame) -> DataFrame:
    """Séjours, durées et dépassements par rue et par jour (jour du dernier relevé du séjour).

    Un séjour = une place occupée sans interruption (même `status_since`). La limite ne court que pendant les heures du
    panneau : une voiture garée la nuit n'est pas en dépassement à 7 h 30. La durée sous limite est mesurée entre deux
    relevés, donc sous-estimée d'au plus un pas : un dépassement compté est certain.
    """
    limited = F.col("max_stay_minutes") < DEFAULT_MAX_STAY
    windows = (sensors.filter("is_occupied")
               .groupBy("kerbside_id", "zone_id", "street", "status_since", F.to_date("observed_local").alias("d"), "max_stay_minutes")
               .agg(F.min("observed_at").alias("first"), F.max("observed_at").alias("last"),
                    F.max("observed_local").alias("last_local"))
               .withColumn("over", limited & ((F.unix_timestamp("last") - F.unix_timestamp("first")) / 60 > F.col("max_stay_minutes"))))
    stays = (windows.groupBy("kerbside_id", "zone_id", "street", "status_since")
             .agg(F.max("last").alias("last"), F.max("last_local").alias("last_local"),
                  F.max(limited.cast("int")).alias("limited"), F.max(F.col("over").cast("int")).alias("over"))
             .withColumn("minutes", (F.unix_timestamp("last") - F.unix_timestamp("status_since")) / 60))
    return (stays.groupBy("zone_id", "street", F.to_date("last_local").alias("local_date"))
            .agg(F.count("*").alias("stays"), F.sum("limited").alias("limited_stays"), F.sum("over").alias("overstays"),
                 F.sum("minutes").alias("stay_minutes")))
