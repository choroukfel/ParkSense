"""Vérifier en lecture seule le calendrier annuel et la parité du rejeu avec Silver."""
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import table
from parksense.features import FEATURE_COLUMNS, features_from_counts
from parksense.jobs.archive_batch import SILVER, validate_calendar


def main():
    spark = sp.get_spark("check-archive-stream", shuffle=16)
    counts = sp.read(spark, table("silver", SILVER))
    validate_calendar(counts)
    print("Calendrier 2019 complet", flush=True)
    # Comparer les six variables sur chaque clé pour éviter qu'une erreur en masque une autre.
    day = "2019-12-02"
    columns = ["zone_id", "observed_at", *FEATURE_COLUMNS]
    daily = counts.filter((F.col("split") == "replay") & (F.to_date("observed_local") == day))
    expected = features_from_counts(daily).select(*columns)
    actual = sp.read(spark, table("silver", f"archive_features_v1_{day}_10m")).select(*columns)
    assert not expected.isEmpty()
    # exceptAll conserve les doublons. Vérifier les deux sens détecte aussi les lignes en trop.
    assert expected.exceptAll(actual).isEmpty()
    assert actual.exceptAll(expected).isEmpty()
    print("Variables identiques sur", actual.count(), "couples segment–instant")
    spark.stop()


if __name__ == "__main__":
    main()
