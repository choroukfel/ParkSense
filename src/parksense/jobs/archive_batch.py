"""Publication des décomptes réels de 2019 dans une table Silver dédiée."""
from pyspark.sql import functions as F

from parksense.config import table
from parksense.jobs.archive_day import archive_times

# Ces noms isolent les archives de l'API actuelle, dont les identifiants de places sont diff?rents.
SILVER = "archive_2019_counts"
GOLD = "archive_2019_occupation"


def prepare_counts(raw):
    # Une ligne = un segment de rue ? un instant. C'est la date locale qui d?cide du mois,
    # m?me si ? Melbourne le 1er octobre commence encore le 30 septembre en UTC.
    rows = archive_times(raw)
    month = F.month("observed_local")
    return (rows.filter(F.year("observed_local") == 2019)
            .withColumn("split", F.when(month <= 9, "train")
                        .when(month == 10, "validation").when(month == 11, "test").otherwise("replay")))


def validate_counts(counts):
    # Contr?ler avant d'?craser Silver. Par exemple, 12 places occup?es sur 10 indiquent une erreur.
    invalid = counts.filter("""
        zone_id IS NULL OR zone_id NOT LIKE 'archive:%' OR street IS NULL OR
        active_bays IS NULL OR active_bays <= 0 OR occupied_bays IS NULL OR
        occupied_bays NOT BETWEEN 0 AND active_bays OR minute(observed_local) % 5 <> 0
        OR second(observed_local) <> 0
    """)
    if not invalid.isEmpty():
        raise ValueError("Décompte historique invalide")
    # Un doublon doublerait le poids de cette zone dans le cube et dans l'entra?nement.
    if not counts.groupBy("zone_id", "observed_at").count().filter("count > 1").isEmpty():
        raise ValueError("Plusieurs lignes pour le même segment au même instant")
    if counts.select(F.to_date("observed_local")).distinct().count() != 365:
        raise ValueError("Archive 2019 incomplète")


if __name__ == "__main__":
    from parksense import spark as sp

    spark = sp.get_spark("archive-batch", shuffle=96)
    raw = spark.read.parquet("/app/data/tmp/melbourne/counts_2019/*.parquet")
    # cache ?vite de relire les douze fichiers pour chaque contr?le et pour l'?criture Delta.
    counts = prepare_counts(raw).cache()
    validate_counts(counts)
    # partitionBy s?pare physiquement les p?riodes pour pouvoir lire octobre sans charger toute l'ann?e.
    sp.overwrite(counts.repartition(16, "split", F.month("observed_local")),
                 table("silver", SILVER), partition="split")
    counts.groupBy("split").agg(F.count("*"), F.sum("active_bays")).show()
    spark.stop()
