"""Comparaison sur la validation réelle d'octobre 2019 ou sur un jeu simulé de test."""
import argparse
import json

from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from parksense.config import HORIZON_MINUTES, SATURATION_THRESHOLD, table
from parksense.features import FEATURE_COLUMNS, archive_examples, training_examples, zone_features


def chronological_split(examples):
    """Réserve les derniers 20 % du temps et écarte toute cible qui atteint le test."""
    first, last = examples.select(F.min("observed_at"), F.max("observed_at")).first()
    if first is None or first == last:
        raise ValueError("Historique insuffisant pour une séparation chronologique")
    cutoff = first + (last - first) * 0.8
    horizon = F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")
    return (examples.filter(F.col("observed_at") + horizon < cutoff),
            examples.filter(F.col("observed_at") >= cutoff))


def metrics(predictions):
    """Précision, rappel et F1 de la classe saturée. AUC ROC sur le score continu."""
    counts = {(r.label, r.prediction): r["count"]
              for r in predictions.groupBy("label", "prediction").count().collect()}
    tp = counts.get((1, 1), 0)
    fp = counts.get((0, 1), 0)
    fn = counts.get((1, 0), 0)
    auc = BinaryClassificationEvaluator(rawPredictionCol="score", metricName="areaUnderROC").evaluate(predictions)
    return {"auc": auc, "precision": tp / max(tp + fp, 1), "recall": tp / max(tp + fn, 1),
            "f1": 2 * tp / max(2 * tp + fp + fn, 1)}


def compare(sensors, *, trees=30, iterations=15):
    zones = zone_features(sensors.filter("source = 'history'"))
    return compare_examples(training_examples(zones), trees=trees, iterations=iterations)


def compare_examples(rows, *, trees=30, iterations=15):
    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
    split = ["split"] if "split" in rows.columns else []
    examples = assembler.transform(rows).select(
        "observed_at", "occupancy_rate", "features", "label", *split).cache()
    try:
        if split:
            train = examples.filter("split = 'train'")
            test = examples.filter("split = 'validation'")
        else:
            train, test = chronological_split(examples)
        for name, part in (("entraînement", train), ("évaluation", test)):
            if part.select("label").distinct().count() != 2:
                raise ValueError(f"Les deux classes sont requises pour le lot de {name}")
        current = (F.col("occupancy_rate") > SATURATION_THRESHOLD).cast("double")
        results = {"persistence": metrics(test.select("label", current.alias("prediction"),
                                                     F.col("occupancy_rate").alias("score")))}
        for name, estimator in [
            ("logistic_regression", LogisticRegression(maxIter=50)),
            ("random_forest", RandomForestClassifier(numTrees=trees, seed=42)),
            ("gbt", GBTClassifier(maxIter=iterations, seed=42)),
        ]:
            model = estimator.fit(train)
            predictions = model.transform(test).select(
                "label", "prediction", vector_to_array("probability")[1].alias("score"))
            results[name] = metrics(predictions)
        return results
    finally:
        examples.unpersist()


if __name__ == "__main__":
    from parksense import spark as sp
    from parksense.jobs.archive_batch import SILVER

    parser = argparse.ArgumentParser()
    parser.add_argument("--simulation", action="store_true")
    args = parser.parse_args()
    spark = sp.get_spark("compare-models", shuffle=96)
    if args.simulation:
        scores = compare(sp.read(spark, table("silver", "sensors")))
    else:
        counts = sp.read(spark, table("silver", SILVER))
        scores = compare_examples(archive_examples(counts, ("train", "validation")))
    print(json.dumps(scores, indent=2))
    spark.stop()
