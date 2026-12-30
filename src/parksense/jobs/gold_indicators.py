"""Silver -> indicateurs Gold du tableau de bord. À lancer après `gold_occupation --team`.

    python -m parksense.jobs.gold_indicators
"""
from parksense import indicators as ind
from parksense import spark as sp
from parksense.config import table
from parksense.retention import write_gold


def main() -> None:
    spark = sp.get_spark("gold-indicators", shuffle=64)
    sensors = ind.published(sp.read(spark, table("silver", "sensors")))
    write_gold(spark, ind.occupancy_by_restriction(sensors), "occupancy_restriction", "month_start")
    write_gold(spark, ind.saturation_by_day(sensors), "saturation_day", "local_date")
    write_gold(spark, ind.stays_by_street(sensors), "street_day", "local_date")
    for name in ("occupancy_restriction", "saturation_day", "street_day"):
        print(f"  {name:22s} {sp.read(spark, table('gold', name)).count():>9,} lignes")
    spark.stop()


if __name__ == "__main__":
    main()
