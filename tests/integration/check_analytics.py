"""Validation locale avec un jour simulé et un lake Delta temporaire."""
import argparse
import os
import sys
from tempfile import TemporaryDirectory


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--profile-week", action="store_true", help="Mesurer les classes sur sept jours")
    args = parser.parse_args()
    # Le test écrit dans un dossier jetable afin de ne pas modifier le lake de l'équipe.
    with TemporaryDirectory() as root:
        os.environ["LAKE_ROOT"] = root
        from parksense import quality, silver, spark as sp
        from parksense.config import table
        from parksense.jobs.compare_models import compare
        from parksense.jobs import generate_history
        from parksense.jobs.gold_occupation import occupation_cube
        from pyspark.sql import functions as F

        days = "7" if args.profile_week else "1"
        sys.argv = ["generate_history", "--days", days, "--step", "30", "--end", "2026-12-22"]
        generate_history.main()
        spark = sp.get_spark("check-analytics", shuffle=4)
        raw = spark.read.parquet(table("landing", "sensors_history")).withColumn("_ingested_at", F.current_timestamp())
        bays = spark.read.csv("/app/data/reference/bays.csv", header=True, inferSchema=True)
        prepared = silver.prepare_sensors(silver.from_history(raw), bays)
        # Simuler aussi les contrôles de Membre 1 avant de calculer les taux.
        tagged = quality.tag(prepared, quality.SENSOR_RULES, ["kerbside_id", "observed_at"])
        # Les restrictions ne sont utilisées ni dans le cube ni dans ces variables.
        grid = spark.createDataFrame([], "zone_id int, dow int, hour int, restriction_type string, max_stay_minutes int")
        clean = silver.conform_sensors(tagged.filter("size(reject_reasons) = 0"), grid)
        if args.profile_week:
            from parksense.jobs.profile_labels import profile

            profile(clean).show(truncate=False)
            spark.stop()
            return
        sp.overwrite(clean, table("silver", "sensors"))
        sensors = sp.read(spark, table("silver", "sensors"))
        active = sensors.filter("is_active_sensor").count()
        assert active > 0
        sp.overwrite(occupation_cube(sensors), table("gold", "occupation"))
        cube = sp.read(spark, table("gold", "occupation"))
        totals = cube.groupBy("period", "is_zone_total").agg(F.sum("readings").alias("n")).collect()
        assert len(totals) == 6 and all(r.n == active for r in totals)
        print("Relevés actifs par niveau :", active)
        # Ces petits modèles vérifient la chaîne. Leurs scores ne servent pas à choisir le modèle final.
        scores = compare(sensors, trees=3, iterations=2)
        assert set(scores) == {"persistence", "logistic_regression", "random_forest", "gbt"}
        assert all(0 <= v <= 1 for result in scores.values() for v in result.values())
        print(scores)
        spark.stop()


if __name__ == "__main__":
    main()
