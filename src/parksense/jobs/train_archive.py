"""Apprendre sur janvier–septembre, choisir en octobre, mesurer une seule fois en novembre."""
import argparse
import json
from pathlib import Path

from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from parksense.config import SATURATION_THRESHOLD, table
from parksense.evaluation import evaluate, score_counts
from parksense.features import FEATURE_COLUMNS, features_from_counts
from parksense.jobs.prepare_training import training_path


def load_examples(spark, run, split):
    """Recalculer les six variables à partir des compteurs, comme pour le futur rejeu."""
    counts = spark.read.parquet(training_path(run, split))
    rows = features_from_counts(counts)
    # MLlib attend une colonne unique contenant les six nombres dans un ordre fixe.
    assembler = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")
    return assembler.transform(rows).select("features", "label", "frequency", "occupancy_rate").cache()


def add_weights(train):
    """Donner le même poids total aux deux classes pour l'essai rééquilibré."""
    totals = {r.label: r.n for r in train.groupBy("label").agg(F.sum("frequency").alias("n")).collect()}
    if set(totals) != {0, 1}:
        raise ValueError("Deux classes sont requises en entraînement")
    # Chaque classe reçoit la moitié du poids total. Si 10 % des exemples sont positifs,
    # leur coefficient vaut 5 et celui des négatifs vaut environ 0,56.
    half = sum(totals.values()) / 2
    factor = F.when(F.col("label") == 1, half / totals[1]).otherwise(half / totals[0])
    return train.withColumn("balanced", F.col("frequency") * factor)


def candidates():
    """Essayer chaque algorithme avec les fréquences naturelles puis les classes équilibrées."""
    for weight in ("frequency", "balanced"):
        # Les paramètres et les graines sont fixes pour isoler l'effet de la pondération.
        yield f"logistic_{weight}", LogisticRegression(weightCol=weight, maxIter=50)
        yield f"forest_{weight}", RandomForestClassifier(weightCol=weight, numTrees=30, seed=42)
        yield f"gbt_{weight}", GBTClassifier(weightCol=weight, maxIter=15, seed=42)


def model_scores(model, examples):
    # La position 1 correspond à la classe « saturation dans 30 minutes ».
    scored = model.transform(examples).select(
        "label", "frequency", vector_to_array("probability")[1].alias("score"))
    return score_counts(scored)


def persistence(examples):
    # Repère métier : prédire que la zone gardera son état, avec la règle stricte > 90 %.
    scored = examples.select("label", "frequency", F.col("occupancy_rate").alias("score"))
    return evaluate(score_counts(scored), SATURATION_THRESHOLD, strict=True)


def save_report(folder, report):
    # Un fichier temporaire protège les résultats déjà obtenus en cas d'interruption.
    temp = folder / "results.tmp"
    temp.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    temp.replace(folder / "results.json")


def train_archive(spark, run):
    train = load_examples(spark, run, "train")
    validation = load_examples(spark, run, "validation")
    folder = Path(table("silver", f"models_2019/{run}"))
    folder.mkdir(parents=True, exist_ok=True)
    report = {"run": run, "features": FEATURE_COLUMNS, "validation": {}}
    weighted = add_weights(train)
    report["validation"]["persistence"] = persistence(validation)
    print("Persistance", report["validation"]["persistence"], flush=True)
    best_f1 = -1
    for name, estimator in candidates():
        print("Entraînement", name, flush=True)
        model = estimator.fit(weighted)
        histogram = model_scores(model, validation)
        # Le seuil de décision porte sur la probabilité prédite. Il est distinct du seuil
        # métier de 90 % d'occupation qui définit la vérité terrain.
        metrics = evaluate(histogram)
        metrics["f1_at_05"] = evaluate(histogram, 0.5)["f1"]
        report["validation"][name] = metrics
        print(name, metrics, flush=True)
        if metrics["f1"] > best_f1:
            best_f1 = metrics["f1"]
            report["selected"] = name
            report["threshold"] = metrics["threshold"]
            # Garder un modèle rechargeable et le seuil choisi ensemble dans le même dossier.
            model.write().overwrite().save(str(folder / name))
            selected_class = type(model)
        save_report(folder, report)

    # Novembre n'intervient qu'après le choix définitif de l'algorithme et du seuil.
    train.unpersist()
    validation.unpersist()
    winner = selected_class.load(str(folder / report["selected"]))
    test = load_examples(spark, run, "test")
    report["test"] = {"persistence": persistence(test),
                      report["selected"]: evaluate(model_scores(winner, test), report["threshold"])}
    save_report(folder, report)
    print("Test final", report["test"], flush=True)
    test.unpersist()


if __name__ == "__main__":
    from parksense import spark as sp

    parser = argparse.ArgumentParser()
    parser.add_argument("run", help="Même identifiant que pour prepare_training")
    args = parser.parse_args()
    spark = sp.get_spark("train-archive", shuffle=16)
    try:
        train_archive(spark, args.run)
    finally:
        spark.stop()
