"""Publication des décomptes réels de 2019 dans une table Silver dédiée."""
from pyspark.sql import functions as F

from parksense.config import table
from parksense.jobs.archive_day import archive_times

# Ces noms isolent les archives de l'API actuelle, dont les identifiants de places sont différents.
SILVER = "archive_2019_counts"
GOLD = "archive_2019_occupation"


def prepare_counts(raw):
    # Une ligne = un segment de rue à un instant. C'est la date locale qui décide du mois,
    # même si à Melbourne le 1er octobre commence encore le 30 septembre en UTC.
    rows = archive_times(raw)
    month = F.month("observed_local")
    return (rows.filter(F.year("observed_local") == 2019)
            .withColumn("split", F.when(month <= 9, "train")
                        .when(month == 10, "validation").when(month == 11, "test").otherwise("replay")))


def validate_calendar(counts):
    """Vérifier que chaque créneau attendu en 2019 existe pour au moins une zone."""
    # Une journée contenant une seule ligne passait l'ancien contrôle des 365 dates.
    # Générer la grille locale puis appliquer exactement les exclusions de changement d'heure.
    grid = counts.sparkSession.sql("""
        SELECT explode(sequence(timestamp '2019-01-01 00:00:00',
                                timestamp '2019-12-31 23:55:00',
                                interval 5 minutes)) AS observed_local
    """)
    expected = archive_times(grid).select("observed_at")
    actual = counts.select("observed_at").distinct()
    missing = expected.join(actual, "observed_at", "left_anti").take(1)
    if missing:
        raise ValueError(f"Archive 2019 incomplète, créneau UTC absent : {missing[0].observed_at}")


def validate_counts(counts):
    # Contrôler avant d'écraser Silver. Par exemple, 12 places occupées sur 10 indiquent une erreur.
    invalid = counts.filter("""
        zone_id IS NULL OR zone_id NOT LIKE 'archive:%' OR street IS NULL OR
        active_bays IS NULL OR active_bays <= 0 OR occupied_bays IS NULL OR
        occupied_bays NOT BETWEEN 0 AND active_bays OR minute(observed_local) % 5 <> 0
        OR observed_at IS NULL OR observed_local IS NULL OR year(observed_local) <> 2019
        OR unix_micros(observed_at) % 300000000 <> 0
    """)
    if not invalid.isEmpty():
        raise ValueError("Décompte historique invalide")
    # Un doublon doublerait le poids de cette zone dans le cube et dans l'entraînement.
    if not counts.groupBy("zone_id", "observed_at").count().filter("count > 1").isEmpty():
        raise ValueError("Plusieurs lignes pour le même segment au même instant")
    validate_calendar(counts)


if __name__ == "__main__":
    from parksense import spark as sp

    spark = sp.get_spark("archive-batch", shuffle=96)
    raw = spark.read.parquet("/app/data/tmp/melbourne/counts_2019/*.parquet")
    # cache évite de relire les douze fichiers pour chaque contrôle et pour l'écriture Delta.
    counts = prepare_counts(raw).cache()
    validate_counts(counts)
    # partitionBy sépare physiquement les périodes pour pouvoir lire octobre sans charger toute l'année.
    sp.overwrite(counts.repartition(16, "split", F.month("observed_local")),
                 table("silver", SILVER), partition="split")
    counts.groupBy("split").agg(F.count("*"), F.sum("active_bays")).show()
    spark.stop()
