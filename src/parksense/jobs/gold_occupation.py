"""Cube d'occupation pour les tableaux de bord."""
from pyspark.sql import DataFrame


def occupation_cube(sensors: DataFrame) -> DataFrame:
    """Par source et zone, détail par rue et totaux horaires, journaliers et mensuels."""
    return sensors.sparkSession.sql("""
        WITH readings AS (
            SELECT source, zone_id, street, CAST(observed_local AS DATE) AS local_date,
                   trunc(CAST(observed_local AS DATE), 'MM') AS month_start,
                   hour, CAST(is_occupied AS INT) AS occupied
            FROM {sensors}
            WHERE is_active_sensor
        )
        SELECT source, zone_id, street, grouping(street) AS is_zone_total,
               month_start, local_date, hour,
               CASE WHEN grouping(local_date) = 1 THEN 'month'
                    WHEN grouping(hour) = 1 THEN 'day' ELSE 'hour' END AS period,
               count(*) AS readings, sum(occupied) AS occupied_readings,
               avg(occupied) AS occupancy_rate
        FROM readings
        GROUP BY source, zone_id, month_start, ROLLUP(local_date, hour), ROLLUP(street)
    """, sensors=sensors)


if __name__ == "__main__":
    from parksense import spark as sp
    from parksense.config import table

    spark = sp.get_spark("gold-occupation")
    cube = occupation_cube(sp.read(spark, table("silver", "sensors")))
    sp.overwrite(cube, table("gold", "occupation"))
