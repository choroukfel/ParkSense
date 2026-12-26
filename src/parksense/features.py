"""Variables calculées sur un relevé Silver complet, en batch ou dans foreachBatch."""
from math import tau

from pyspark.sql import DataFrame, functions as F

from parksense.config import HORIZON_MINUTES, MIN_BAYS_PER_ZONE, SATURATION_THRESHOLD

FEATURE_COLUMNS = ["occupancy_rate", "active_bays", "hour_sin", "hour_cos", "dow_sin", "dow_cos"]


def zone_features(sensors: DataFrame) -> DataFrame:
    """Silver garantit une ligne par place et instant. Le regroupement reste en UTC."""
    counts = (sensors.filter("is_active_sensor AND zone_id IS NOT NULL")
             .groupBy("source", "zone_id", "observed_at", "hour", "dow")
             .agg(F.count("*").alias("active_bays"),
                  F.sum(F.col("is_occupied").cast("int")).alias("occupied_bays")))
    return features_from_counts(counts)


def features_from_counts(counts: DataFrame) -> DataFrame:
    """Même calcul pour les agrégats historiques et les instantanés du rejeu."""
    zones = (counts.filter(F.col("active_bays") >= MIN_BAYS_PER_ZONE)
             .withColumn("occupancy_rate", F.col("occupied_bays") / F.col("active_bays")))
    # Minuit est proche de 23 h, et lundi de dimanche.
    for name, length in (("hour", 24), ("dow", 7)):
        angle = F.col(name) * (tau / length)
        zones = zones.withColumn(name + "_sin", F.sin(angle)).withColumn(name + "_cos", F.cos(angle))
    return zones


def training_examples(zones: DataFrame) -> DataFrame:
    """Jointure exacte à t + horizon. Un relevé manquant ne devient jamais un label négatif."""
    keys = ["source", "zone_id"]
    if "split" in zones.columns:
        keys.append("split")
    future = zones.select(
        *keys,
        (F.col("observed_at") - F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")).alias("observed_at"),
        (F.col("occupancy_rate") > SATURATION_THRESHOLD).cast("double").alias("label"),
    )
    return zones.join(future, keys + ["observed_at"], "inner")


def archive_examples(counts: DataFrame, splits=("train", "validation", "test")) -> DataFrame:
    """Décembre est réservé au rejeu. Les cibles ne franchissent jamais une partition."""
    if not set(splits) <= {"train", "validation", "test"}:
        raise ValueError("Période interdite pour le ML")
    rows = counts.filter((F.col("source") == "melbourne_archive")
                         & (F.year("observed_local") == 2019) & F.col("split").isin(*splits))
    return training_examples(features_from_counts(rows))
