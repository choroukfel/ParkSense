"""Tester le modèle figé sur les cinq mois de 2020 et exporter des scores pour la démo."""
import json
from pathlib import Path

from pyspark.ml.classification import GBTClassificationModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import table
from parksense.evaluation import evaluate
from parksense.features import FEATURE_COLUMNS, features_from_counts, training_examples
from parksense.jobs.archive_day import archive_times
from parksense.jobs.prepare_training import compact_examples
from parksense.jobs.train_archive import model_scores, persistence


def monthly_examples(raw):
    # Les deux observations de chaque exemple doivent appartenir au même mois.
    # Le 26 mai est incomplet. On garde les jours 1 à 25 des cinq mois, heure de Melbourne.
    local = F.col("observed_local")
    counts = (archive_times(raw)
              .filter((F.year(local) == 2020) & F.month(local).between(1, 5) & (F.dayofmonth(local) <= 25))
              .withColumn("split", F.month(local)))
    return compact_examples(training_examples(features_from_counts(counts)))


def demo_scores(spark, model, assembler):
    # Pour 10 places, précalculer tous les cas illustratifs. L'application reste utilisable
    # sur un ordinateur sans Spark. L'ordre aplati est jour, heure, nombre de places occupées.
    grid = spark.sql("""
        SELECT d.id + 1 AS dow, h.id AS hour, 10 AS active_bays, n.id AS occupied_bays
        FROM range(7) d CROSS JOIN range(24) h CROSS JOIN range(11) n
    """)
    scores = model.transform(assembler.transform(features_from_counts(grid)))
    return [row.score for row in scores.orderBy("dow", "hour", "occupied_bays")
            .select(vector_to_array("probability")[1].alias("score")).collect()]


def main(spark):
    folder = Path(table("silver", "models_2019/riyadh-01"))
    report = json.loads((folder / "results.json").read_text())
    if report["selected"] != "gbt_balanced" or report["features"] != FEATURE_COLUMNS:
        raise ValueError("Campagne ou ordre des variables inattendu")
    # Aucune optimisation sur 2020. Les arbres et le seuil sont ceux choisis en octobre 2019.
    model = GBTClassificationModel.load(str(folder / report["selected"]))
    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
    raw = spark.read.parquet("/app/data/tmp/melbourne/counts_2020/*.parquet")
    examples = assembler.transform(features_from_counts(monthly_examples(raw))).select(
        "split", "label", "frequency", "features", "occupancy_rate").cache()
    results = {"run": report["run"], "threshold": report["threshold"], "months": []}
    for month in range(1, 6):
        rows = examples.filter(F.col("split") == month)
        metrics = evaluate(model_scores(model, rows), report["threshold"])
        results["months"].append({"month": month, "gbt": metrics, "persistence": persistence(rows)})
        print(month, metrics, flush=True)
    examples.unpersist()
    results["demo"] = demo_scores(spark, model, assembler)
    (folder / "drift.json").write_text(json.dumps(results, indent=2), encoding="utf-8")


if __name__ == "__main__":
    session = sp.get_spark("measure-drift", shuffle=64)
    try:
        main(session)
    finally:
        session.stop()
