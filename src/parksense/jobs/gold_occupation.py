"""Cube d'occupation pour les tableaux de bord."""
from pyspark.sql import DataFrame


def occupation_cube(sensors: DataFrame) -> DataFrame:
    """Par source et zone, détail par rue et totaux horaires, journaliers et mensuels."""
    # Un relevé individuel contribue pour une place active et zéro ou une place occupée.
    return cube_from_counts(sensors.filter("is_active_sensor").selectExpr(
        "source", "zone_id", "street", "observed_local", "hour",
        "1 AS active_bays", "CAST(is_occupied AS INT) AS occupied_bays"))


def cube_from_counts(counts: DataFrame) -> DataFrame:
    # Les deux ROLLUP croisent trois niveaux de temps (heure, jour, mois) et deux niveaux de lieu.
    # grouping(street) distingue le total d'une zone d'une rue dont le nom manque.
    # Les taux se calculent sur les sommes : 1/2 et 1/1 donnent 2/3 pour la zone.
    return counts.sparkSession.sql("""
        WITH readings AS (
            SELECT source, zone_id, street, CAST(observed_local AS DATE) AS local_date,
                   trunc(CAST(observed_local AS DATE), 'MM') AS month_start,
                   hour, active_bays, occupied_bays
            FROM {counts}
        )
        SELECT source, zone_id, street, grouping(street) AS is_zone_total,
               month_start, local_date, hour,
               CASE WHEN grouping(local_date) = 1 THEN 'month'
                    WHEN grouping(hour) = 1 THEN 'day' ELSE 'hour' END AS period,
               sum(active_bays) AS readings, sum(occupied_bays) AS occupied_readings,
               sum(occupied_bays) / sum(active_bays) AS occupancy_rate
        FROM readings
        GROUP BY source, zone_id, month_start, ROLLUP(local_date, hour), ROLLUP(street)
    """, counts=counts)


if __name__ == "__main__":
    import argparse
    from parksense import spark as sp
    from parksense.config import table
    from parksense.jobs.archive_batch import GOLD, SILVER
    from parksense.retention import write_gold

    parser = argparse.ArgumentParser()
    parser.add_argument("--team", action="store_true", help="Lire le Silver courant de l'équipe")
    args = parser.parse_args()
    spark = sp.get_spark("gold-occupation", shuffle=64)
    # Les tables de destination diffèrent pour préserver le cube de l'équipe.
    if args.team:
        # Gold est conservé sans limite alors que Silver est purgé à 12 mois : les mois anciens ne sont pas recalculés.
        write_gold(spark, occupation_cube(sp.read(spark, table("silver", "sensors"))), "occupation", "month_start")
    else:
        counts = sp.read(spark, table("silver", SILVER)).filter("source = 'melbourne_archive'")
        sp.overwrite(cube_from_counts(counts), table("gold", GOLD))
    spark.stop()
