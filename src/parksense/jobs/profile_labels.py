"""Fréquence de la saturation parmi les exemples utilisables par le modèle."""
from pyspark.sql import functions as F

from parksense.features import archive_examples

if __name__ == "__main__":
    from parksense import spark as sp
    from parksense.config import table
    from parksense.jobs.archive_batch import SILVER

    spark = sp.get_spark("profile-labels", shuffle=96)
    # Compter après la jointure à +30 minutes mesure le déséquilibre réellement vu par le modèle.
    counts = sp.read(spark, table("silver", SILVER))
    archive_examples(counts).groupBy("split").agg(
        F.count("*").alias("examples"), F.sum("label").alias("saturated"),
        F.round(100 * F.avg("label"), 3).alias("pct_saturated")).show()
    spark.stop()
