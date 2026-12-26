"""Compare les décomptes Silver avec les relevés individuels réservés au rejeu."""
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import table
from parksense.jobs.archive_batch import GOLD, SILVER


def main():
    spark = sp.get_spark("check-archive", shuffle=48)
    day = "2019-12-02"
    readings = spark.read.parquet(table("landing", f"archive_2019/replay/day={day}"))
    keys = ["source", "zone_id", "street", "observed_at"]
    # Recompter les places une ? une, ind?pendamment des agr?gats d?j? calcul?s dans Silver.
    expected = (readings.filter("is_active_sensor").groupBy(*keys)
                .agg(F.count("*").alias("active_bays"),
                     F.sum(F.col("is_occupied").cast("long")).alias("occupied_bays")))
    counts = sp.read(spark, table("silver", SILVER))
    actual = (counts.filter((F.col("split") == "replay") & (F.to_date("observed_local") == day))
              .select(*expected.columns))
    # La diff?rence dans les deux sens d?tecte les lignes manquantes, en trop ou dupliqu?es.
    differences = expected.exceptAll(actual).unionByName(actual.exceptAll(expected)).count()
    assert differences == 0, differences
    print(day, "segments × instants identiques", actual.count(), flush=True)
    # Chaque niveau Gold doit retrouver ? la fois le nombre total et le nombre occup? de Silver.
    totals = counts.selectExpr("sum(active_bays)", "sum(occupied_bays)").first()
    cube = sp.read(spark, table("gold", GOLD))
    levels = cube.groupBy("period", "is_zone_total").sum("readings", "occupied_readings").collect()
    assert len(levels) == 6 and all(tuple(r[2:]) == tuple(totals) for r in levels)
    print("Totaux par niveau", totals)
    spark.stop()


if __name__ == "__main__":
    main()
