"""Cube horaire d'occupation pour les tableaux de bord."""
from pyspark.sql import DataFrame


def occupation_cube(sensors: DataFrame) -> DataFrame:
    """Une ligne par source et heure locale, par rue et pour la zone entière."""
    return sensors.sparkSession.sql("""
        WITH active AS (
            SELECT source, zone_id, street, observed_local, hour, is_occupied
            FROM {sensors}
            WHERE is_active_sensor
        ), readings AS (
            SELECT source, zone_id, street, CAST(observed_local AS DATE) AS local_date,
                   hour, CAST(is_occupied AS INT) AS occupied
            FROM active
        )
        SELECT source, zone_id, street, grouping(street) AS is_zone_total,
               trunc(local_date, 'MM') AS month_start, local_date, hour,
               count(*) AS readings, sum(occupied) AS occupied_readings,
               avg(occupied) AS occupancy_rate
        FROM readings
        GROUP BY source, zone_id, local_date, hour, ROLLUP(street)
    """, sensors=sensors)


if __name__ == "__main__":
    from parksense import spark as sp
    from parksense.config import table

    spark = sp.get_spark("gold-occupation")
    cube = occupation_cube(sp.read(spark, table("silver", "sensors")))
    sp.overwrite(cube, table("gold", "occupation"))
