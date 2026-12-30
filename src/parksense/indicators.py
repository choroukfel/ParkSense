"""Indicateurs de décision calculés sur Silver, sans entrée-sortie : testables sur quelques lignes.

Ils complètent le cube d'occupation du Membre 2 : durées, dépassements, minutes de saturation, type de restriction.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from parksense.config import DEFAULT_MAX_STAY, MIN_BAYS_PER_ZONE, SATURATION_THRESHOLD, TZ

MIN_CELL = 5                     # une cellule d'amendes sous ce nombre pourrait désigner une personne : non publiée


def cadence(history_step: int) -> Column:
    """Minutes représentées par un relevé. L'historique est au pas de 5 min, le flux et le rejeu d'une minute."""
    return F.when(F.col("source") == "history", history_step).otherwise(1)


def boundary(sensors: DataFrame) -> tuple[int, str]:
    """(fin de l'historique en secondes, source qui le prolonge).

    L'API de la ville si elle fournit des capteurs actifs, sinon le rejeu. Jamais les deux : même place, deux états.
    """
    end = sensors.filter("source = 'history'").agg(F.unix_timestamp(F.max("observed_at"))).first()[0] or 0
    api = sensors.filter("source = 'melbourne_api' AND is_active_sensor").filter(F.unix_timestamp("observed_at") > end)
    return end, "replay" if api.isEmpty() else "melbourne_api"


def reconcile(sensors: DataFrame) -> DataFrame:
    """Vue unique batch + flux : l'historique fait foi jusqu'à son dernier relevé, le flux complète après."""
    end, live = boundary(sensors)
    after = F.unix_timestamp("observed_at") > end
    return sensors.filter(F.col("is_active_sensor") & F.col("zone_id").isNotNull()
                          & ((F.col("source") == "history") | ((F.col("source") == live) & after)))


def reconcile_cube(cube: DataFrame, live: str, history_step: int) -> DataFrame:
    """Même règle sur le cube horaire. Des place-minutes rendent comparables des relevés de cadences différentes."""
    hours = cube.filter("period = 'hour' AND is_zone_total = 1 AND zone_id IS NOT NULL")
    slot = F.unix_date("local_date") * 24 + F.col("hour")          # numéro d'heure, comparable d'un jour à l'autre
    end = hours.filter("source = 'history'").agg(F.max(slot)).first()[0]
    keep = F.col("source") == "history"
    keep |= (F.col("source") == live) & (slot > (end if end is not None else -1))
    return hours.filter(keep).select(
        "zone_id", "local_date", "hour", "source",
        (F.col("readings") * cadence(history_step)).alias("place_minutes"),
        (F.col("occupied_readings") * cadence(history_step)).alias("occupied_minutes"))


def occupancy_by_restriction(sensors: DataFrame, history_step: int) -> DataFrame:
    """Cube zone x heure x jour de semaine x type de restriction x mois."""
    return (sensors.withColumn("m", cadence(history_step))
            .groupBy("zone_id", F.trunc("observed_local", "MM").alias("month_start"), "dow", "hour", "restriction_type")
            .agg(F.sum("m").cast("long").alias("place_minutes"),
                 F.sum(F.when(F.col("is_occupied"), F.col("m")).otherwise(0)).cast("long").alias("occupied_minutes")))


def saturation_by_day(sensors: DataFrame, history_step: int) -> DataFrame:
    """Minutes de saturation par zone et par jour, sur les zones d'au moins 5 capteurs actifs."""
    instants = (sensors.groupBy("source", "zone_id", F.to_date("observed_local").alias("local_date"), "observed_at")
                .agg(F.count("*").alias("bays"), F.avg(F.col("is_occupied").cast("int")).alias("rate"))
                .filter(F.col("bays") >= MIN_BAYS_PER_ZONE).withColumn("m", cadence(history_step)))
    return (instants.groupBy("zone_id", "local_date")
            .agg(F.sum(F.when(F.col("rate") > SATURATION_THRESHOLD, F.col("m")).otherwise(0)).cast("long").alias("saturated_minutes"),
                 F.sum("m").cast("long").alias("observed_minutes"), F.max("rate").alias("peak_rate")))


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


def fines_by_zone_hour(fines: DataFrame) -> DataFrame:
    """Amendes agrégées par zone, heure et mois. Aucune ligne individuelle, petites cellules masquées."""
    local = F.from_utc_timestamp("issued_at", TZ)
    return (fines.filter("zone_id IS NOT NULL")
            .groupBy("zone_id", F.trunc(local, "MM").alias("month_start"), F.hour(local).alias("hour"))
            .agg(F.count("*").alias("fines"), F.sum("amount_aud").alias("amount_aud"))
            .filter(F.col("fines") >= MIN_CELL))
