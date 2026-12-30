"""Transformations Bronze -> Silver, sans entrée-sortie : testables sur quelques lignes en mémoire."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from parksense.config import DEFAULT_MAX_STAY, SENSOR_ACTIVE_DAYS, TZ

SENSOR_JSON = T.StructType([
    T.StructField("kerbsideid", T.StringType()), T.StructField("zone_number", T.IntegerType()),
    T.StructField("status_description", T.StringType()), T.StructField("status_timestamp", T.StringType()),
    T.StructField("lastupdated", T.StringType()), T.StructField("observed_at", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("location", T.StructType([T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType())]))])


def from_stream(df: DataFrame) -> DataFrame:
    j = F.from_json("value", SENSOR_JSON)
    return df.withColumn("j", j).select(
        F.col("j.kerbsideid").cast("int").alias("kerbside_id"), F.col("j.status_description").alias("status"),
        F.to_timestamp("j.status_timestamp").alias("status_since"), F.to_timestamp("j.observed_at").alias("observed_at"),
        F.col("j.location.lat").alias("lat"), F.col("j.location.lon").alias("lon"),
        F.coalesce("j.source", F.lit("inconnue")).alias("source"), "_ingested_at")


def prepare_sensors(df: DataFrame, bays: DataFrame) -> DataFrame:
    """Colonnes nécessaires aux contrôles : place connue ? relevé dans le futur ?"""
    known = bays.select("kerbside_id", "zone_id", "street", F.lit(True).alias("_known"))
    return (df.join(F.broadcast(known), "kerbside_id", "left")
            .withColumn("is_known_bay", F.coalesce("_known", F.lit(False))).drop("_known")
            .withColumn("ingestion_delay_s", F.unix_timestamp("_ingested_at") - F.unix_timestamp("observed_at")))


def conform_sensors(valid: DataFrame, rules_by_hour: DataFrame) -> DataFrame:
    """Lignes valides -> modèle Silver : typées, enrichies de la restriction en vigueur à l'heure locale."""
    local = F.from_utc_timestamp("observed_at", TZ)
    return (valid
            .withColumn("dow", ((F.dayofweek(local) + 5) % 7 + 1).cast("int"))      # 1 = lundi ... 7 = dimanche
            .withColumn("hour", F.hour(local))
            .join(F.broadcast(rules_by_hour), ["zone_id", "dow", "hour"], "left")
            .select(
                "kerbside_id", "zone_id", "street", "observed_at", local.alias("observed_local"), "dow", "hour",
                (F.col("status") == "Present").alias("is_occupied"), "status_since",
                # Un capteur muet depuis une semaine est en panne : le compter fausserait les taux d'occupation
                (F.col("status_since") >= F.col("observed_at") - F.expr(f"INTERVAL {SENSOR_ACTIVE_DAYS} DAYS")).alias("is_active_sensor"),
                F.coalesce("restriction_type", F.lit("aucune")).alias("restriction_type"),
                F.coalesce("max_stay_minutes", F.lit(DEFAULT_MAX_STAY)).alias("max_stay_minutes"),
                "source", "_ingested_at", F.to_date("observed_at").alias("event_date")))
