"""Fréquence de la saturation parmi les exemples utilisables par le modèle."""
from pyspark.sql import functions as F

from parksense.features import archive_examples, training_examples, zone_features
from parksense.jobs.compare_models import chronological_split


def profile(sensors):
    # Cette fonction couvre le simulateur. Les archives r?elles ont d?j? leurs p?riodes d?finies.
    examples = training_examples(zone_features(sensors.filter("source = 'history'"))).cache()
    try:
        train, test = chronological_split(examples)
        rows = train.withColumn("period", F.lit("train")).unionByName(
            test.withColumn("period", F.lit("test")))
        # Chaque label vaut 0 ou 1. Leur somme compte les saturations et leur moyenne donne la fr?quence.
        stats = (rows.groupBy("period")
                 .agg(F.count("*").alias("examples"), F.sum("label").cast("long").alias("saturated"),
                      F.round(100 * F.avg("label"), 3).alias("pct_saturated"))
                 .orderBy("period"))
        return stats.localCheckpoint(eager=True)
    finally:
        examples.unpersist()


if __name__ == "__main__":
    import argparse
    from parksense import spark as sp
    from parksense.config import table
    from parksense.jobs.archive_batch import SILVER

    parser = argparse.ArgumentParser()
    parser.add_argument("--simulation", action="store_true")
    args = parser.parse_args()
    spark = sp.get_spark("profile-labels", shuffle=96)
    if args.simulation:
        profile(sp.read(spark, table("silver", "sensors"))).show(truncate=False)
    else:
        # Compter apr?s la jointure ? +30 minutes mesure le d?s?quilibre r?ellement vu par le mod?le.
        counts = sp.read(spark, table("silver", SILVER))
        archive_examples(counts).groupBy("split").agg(
            F.count("*").alias("examples"), F.sum("label").alias("saturated"),
            F.round(100 * F.avg("label"), 3).alias("pct_saturated")).show()
    spark.stop()
