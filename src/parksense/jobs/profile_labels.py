"""Fréquence de la saturation parmi les exemples utilisables par le modèle."""
from pyspark.sql import functions as F

from parksense.features import training_examples, zone_features
from parksense.jobs.compare_models import chronological_split


def profile(sensors):
    examples = training_examples(zone_features(sensors.filter("source = 'history'"))).cache()
    try:
        train, test = chronological_split(examples)
        rows = train.withColumn("period", F.lit("train")).unionByName(
            test.withColumn("period", F.lit("test")))
        stats = (rows.groupBy("period")
                 .agg(F.count("*").alias("examples"), F.sum("label").cast("long").alias("saturated"),
                      F.round(100 * F.avg("label"), 3).alias("pct_saturated"))
                 .orderBy("period"))
        return stats.localCheckpoint(eager=True)
    finally:
        examples.unpersist()


if __name__ == "__main__":
    from parksense import spark as sp
    from parksense.config import table

    spark = sp.get_spark("profile-labels")
    profile(sp.read(spark, table("silver", "sensors"))).show(truncate=False)
