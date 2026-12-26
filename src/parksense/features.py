"""Variables calculées sur un relevé Silver complet, en batch ou dans foreachBatch."""
from math import tau

from pyspark.sql import DataFrame, functions as F

from parksense.config import HORIZON_MINUTES, MIN_BAYS_PER_ZONE, SATURATION_THRESHOLD

# Ces six valeurs sont connues au moment de pr?dire. Leur ordre dans le vecteur doit rester fixe.
# La r?ponse future (label) ne doit jamais devenir une entr?e du mod?le.
FEATURE_COLUMNS = ["occupancy_rate", "active_bays", "hour_sin", "hour_cos", "dow_sin", "dow_cos"]


def zone_features(sensors: DataFrame) -> DataFrame:
    """Silver garantit une ligne par place et instant. Le regroupement reste en UTC."""
    # ? 10 h, 8 places occup?es parmi 10 actives donnent un taux instantan? de 0,8.
    # On attend un instantan? complet du rejeu avant de compter les places.
    counts = (sensors.filter("is_active_sensor AND zone_id IS NOT NULL")
             .groupBy("source", "zone_id", "observed_at", "hour", "dow")
             .agg(F.count("*").alias("active_bays"),
                  F.sum(F.col("is_occupied").cast("int")).alias("occupied_bays")))
    return features_from_counts(counts)


def features_from_counts(counts: DataFrame) -> DataFrame:
    """Même calcul pour les agrégats historiques et les instantanés du rejeu."""
    # En dessous de cinq places, une seule voiture modifierait le taux d'au moins 25 points.
    zones = (counts.filter(F.col("active_bays") >= MIN_BAYS_PER_ZONE)
             .withColumn("occupancy_rate", F.col("occupied_bays") / F.col("active_bays")))
    # Minuit est proche de 23 h, et lundi de dimanche.
    for name, length in (("hour", 24), ("dow", 7)):
        # tau vaut 2?. Les deux coordonn?es positionnent l'heure sur un cercle, comme sur une horloge.
        angle = F.col(name) * (tau / length)
        zones = zones.withColumn(name + "_sin", F.sin(angle)).withColumn(name + "_cos", F.cos(angle))
    return zones


def training_examples(zones: DataFrame) -> DataFrame:
    """Jointure exacte à t + horizon. Un relevé manquant ne devient jamais un label négatif."""
    keys = ["source", "zone_id"]
    # La cl? split interdit ? une ligne de septembre d'utiliser la r?ponse d'octobre.
    if "split" in zones.columns:
        keys.append("split")
    # On recule l'horodatage de 10 h 30 ? 10 h pour joindre sa r?ponse aux variables de 10 h.
    # Un taux de 90 % exactement donne 0, un taux de 95 % donne 1.
    future = zones.select(
        *keys,
        (F.col("observed_at") - F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")).alias("observed_at"),
        (F.col("occupancy_rate") > SATURATION_THRESHOLD).cast("double").alias("label"),
    )
    # inner conserve uniquement les couples complets. Sans mesure future, la r?ponse est inconnue.
    return zones.join(future, keys + ["observed_at"], "inner")


def archive_examples(counts: DataFrame, splits=("train", "validation", "test")) -> DataFrame:
    """Décembre est réservé au rejeu. Les cibles ne franchissent jamais une partition."""
    if not set(splits) <= {"train", "validation", "test"}:
        raise ValueError("Période interdite pour le ML")
    rows = counts.filter((F.col("source") == "melbourne_archive")
                         & (F.year("observed_local") == 2019) & F.col("split").isin(*splits))
    return training_examples(features_from_counts(rows))
