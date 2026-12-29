"""Réentraînement quotidien sur Silver : entraînement -> évaluation -> promotion -> prévisions.

    python -m parksense.jobs.daily_model train    2026-12-28
    python -m parksense.jobs.daily_model evaluate 2026-12-28
    python -m parksense.jobs.daily_model promote  2026-12-28
    python -m parksense.jobs.daily_model forecast

Les variables, les six variantes, les poids et les mesures sont ceux du Membre 2 (features.py, train_archive.py,
evaluation.py). Ce job n'ajoute que le découpage glissant, la comparaison au modèle en production et le registre.
Chaque étape relit son dossier de campagne : Airflow peut en relancer une seule.
"""
import argparse
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import mlflow
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import (DAILY_EXPERIMENT, DAILY_MODEL_NAME, HORIZON_MINUTES, MODEL_ALIAS, SATURATION_THRESHOLD,
                              table)
from parksense.evaluation import evaluate
from parksense.features import FEATURE_COLUMNS, features_from_counts, training_examples, zone_features
from parksense.indicators import reconcile
from parksense.jobs.model_registry import load_version, log_pipeline
from parksense.jobs.prepare_training import compact_examples
from parksense.jobs.train_archive import add_weights, candidates, model_scores, persistence

SPLITS = {"train": 0.70, "validation": 0.85, "test": 1.0}      # bornes en fraction de la durée disponible
KEEP_RUNS = 7
FORECAST_HOURS = 24


def folder(run: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", run):
        raise ValueError("Nom de campagne invalide")
    return Path(table("silver", f"models_daily/{run}"))


def read_report(run: str) -> dict:
    return json.loads((folder(run) / "report.json").read_text())


def save_report(run: str, report: dict) -> None:
    temp = folder(run) / "report.tmp"
    temp.write_text(json.dumps(report, indent=2))
    temp.replace(folder(run) / "report.json")


def temporal_split(zones: DataFrame) -> DataFrame:
    """Entraînement, validation puis test, dans l'ordre du temps. `split` est une clé de la jointure à +30 min :
    aucune cible ne peut venir de la période suivante."""
    low, high = zones.select(F.min(F.unix_timestamp("observed_at")), F.max(F.unix_timestamp("observed_at"))).first()
    if low is None or high - low < 86400:
        raise ValueError("Il faut au moins une journée d'historique pour entraîner")
    t = F.unix_timestamp("observed_at")
    return zones.withColumn("split", F.when(t < low + (high - low) * SPLITS["train"], "train")
                            .when(t < low + (high - low) * SPLITS["validation"], "validation").otherwise("test"))


def assembler() -> VectorAssembler:
    return VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features")


def examples(spark, run: str, split: str) -> DataFrame:
    rows = features_from_counts(spark.read.parquet(str(folder(run) / "examples")).filter(F.col("split") == split))
    return assembler().transform(rows).select("features", "label", "frequency", "occupancy_rate").cache()


def train(spark, run: str) -> None:
    out = folder(run)
    if out.exists():
        shutil.rmtree(out)                       # relance de la même campagne
    out.mkdir(parents=True)
    # Le rejeu recopie l'historique, décalé de semaines entières : l'inclure mettrait des exemples d'entraînement en test
    sensors = sp.read(spark, table("silver", "sensors")).filter("source <> 'replay'")
    compact_examples(training_examples(temporal_split(zone_features(sensors)))).coalesce(4).write.parquet(str(out / "examples"))
    fit, validation = add_weights(examples(spark, run, "train")), examples(spark, run, "validation")
    report = {"run": run, "validation": {"persistence": persistence(validation)}}
    best = None
    for name, estimator in candidates():
        model = estimator.fit(fit)
        metrics = report["validation"][name] = evaluate(model_scores(model, validation))      # seuil choisi ici, jamais en test
        print(f"  {name:20s} F1 {metrics['f1']:.4f}  AUC {metrics['auc']:.4f}", flush=True)
        if best is None or metrics["f1"] > best[1]["f1"]:
            best = (name, metrics, model)
    report |= {"selected": best[0], "threshold": best[1]["threshold"]}
    PipelineModel([assembler(), best[2]]).write().save(str(out / "pipeline"))
    save_report(run, report)
    for old in sorted((p for p in out.parent.iterdir() if p.is_dir()), key=lambda p: p.stat().st_mtime)[:-KEEP_RUNS]:
        shutil.rmtree(old)


def production(client: MlflowClient):
    """Version en production, ou None au tout premier passage."""
    try:
        return client.get_model_version_by_alias(DAILY_MODEL_NAME, MODEL_ALIAS)
    except MlflowException as e:
        if e.error_code in ("RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"):
            return None
        raise                                    # MLflow en panne n'est pas « aucun modèle »


def log_metrics(prefix: str, values: dict) -> None:
    mlflow.log_metrics({f"{prefix}.{k}": float(v) for k, v in values.items()})


def evaluate_run(spark, run: str) -> None:
    """Le candidat et le modèle en production sont mesurés sur la même période de test, jamais vue par le candidat."""
    report, client, test = read_report(run), MlflowClient(), examples(spark, run, "test")
    pipeline = PipelineModel.load(str(folder(run) / "pipeline"))
    report["test"] = {"persistence": persistence(test),
                      "candidate": evaluate(model_scores(pipeline.stages[1], test), report["threshold"])}
    current = production(client)
    if current:
        model, threshold, _ = load_version(client, current.version, DAILY_MODEL_NAME)
        report["production_version"] = current.version
        report["test"]["production"] = evaluate(model_scores(model.stages[1], test), threshold)
    mlflow.set_experiment(DAILY_EXPERIMENT)
    with mlflow.start_run(run_name=run, tags={"origin": "airflow"}) as active:
        mlflow.log_params({"selected": report["selected"], "threshold": report["threshold"], "features": FEATURE_COLUMNS,
                           "horizon_minutes": HORIZON_MINUTES, "split": SPLITS,
                           "silver_version": sp.DeltaTable.forPath(spark, table("silver", "sensors")).history(1).first().version})
        for name, values in report["validation"].items():
            log_metrics(f"validation.{name}", values)
        for name, values in report["test"].items():
            log_metrics(f"test.{name}", values)
        uri = log_pipeline(pipeline, report["threshold"], active.info.run_id)
        if not client.search_registered_models(filter_string=f"name = '{DAILY_MODEL_NAME}'"):
            client.create_registered_model(DAILY_MODEL_NAME)
        entry = client.create_model_version(DAILY_MODEL_NAME, uri, active.info.run_id, tags={"campaign": run})
    report |= {"version": entry.version, "run_id": active.info.run_id}
    save_report(run, report)
    print(json.dumps({k: {m: round(v[m], 4) for m in ("auc", "precision", "recall", "f1")} for k, v in report["test"].items()}))


def should_promote(test: dict) -> bool:
    """Promu si son F1 dépasse strictement celui de la production, ou s'il n'y a encore rien en production."""
    return "production" not in test or test["candidate"]["f1"] > test["production"]["f1"]


def promote(spark, run: str) -> None:
    report, client = read_report(run), MlflowClient()
    current = production(client)
    if current and current.version not in (report.get("production_version"), report["version"]):
        raise SystemExit("La production a changé depuis l'évaluation : relancer l'étape evaluate.")
    report["promoted"] = should_promote(report["test"])
    if report["promoted"]:
        client.set_registered_model_alias(DAILY_MODEL_NAME, MODEL_ALIAS, report["version"])
    save_report(run, report)
    t = report["test"]
    row = [(run, datetime.now(timezone.utc), report["selected"], str(report["version"]), report["promoted"],
            *(float(t["candidate"][k]) for k in ("auc", "precision", "recall", "f1")),
            float(t["production"]["f1"]) if "production" in t else None, float(t["persistence"]["f1"]))]
    df = spark.createDataFrame(row, "run STRING, trained_at TIMESTAMP, algorithm STRING, version STRING, promoted BOOLEAN, "
                                    "auc DOUBLE, precision DOUBLE, recall DOUBLE, f1 DOUBLE, production_f1 DOUBLE, "
                                    "persistence_f1 DOUBLE")
    sp.upsert(spark, df, table("gold", "model_run"), ["run"])
    print(f"Version {report['version']} ({report['selected']}) : {'PROMUE' if report['promoted'] else 'non promue'}, "
          f"F1 {t['candidate']['f1']:.4f} contre {t['production']['f1'] if 'production' in t else 'aucune production'}")


def forecast(spark) -> None:
    """Prévisions des dernières 24 h avec le modèle en production, et résultat réel quand il est déjà connu."""
    client = MlflowClient()
    current = production(client)
    if not current:
        raise SystemExit("Aucun modèle en production : lancer train, evaluate puis promote.")
    model, threshold, _ = load_version(client, current.version, DAILY_MODEL_NAME)
    sensors = reconcile(sp.read(spark, table("silver", "sensors")))
    end = sensors.agg(F.unix_timestamp(F.max("observed_at"))).first()[0]
    recent = sensors.filter(F.unix_timestamp("observed_at") > end - FORECAST_HOURS * 3600)
    zones = zone_features(recent).cache()
    # Batch et flux peuvent se suivre dans la fenêtre : la cible se cherche sans tenir compte de la source
    actual = zones.select("zone_id", (F.col("observed_at") - F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")).alias("observed_at"),
                          (F.col("occupancy_rate") > SATURATION_THRESHOLD).alias("actual"))
    out = (model.transform(zones).withColumn("score", vector_to_array("probability")[1])
           .join(actual, ["zone_id", "observed_at"], "left")
           .select("zone_id", "observed_at", (F.col("observed_at") + F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")).alias("target_at"),
                   "active_bays", "occupancy_rate", "score", F.lit(float(threshold)).alias("threshold"),
                   (F.col("score") >= threshold).alias("alert"), "actual",
                   F.lit(str(current.version)).alias("model_version"), F.current_timestamp().alias("predicted_at")))
    sp.overwrite(out.coalesce(2), table("gold", "forecast"))
    done = sp.read(spark, table("gold", "forecast"))
    last = done.agg(F.max("observed_at")).first()[0]
    now = done.filter(F.col("observed_at") == F.lit(last))
    print(f"{done.count():,} prévisions, dernier relevé {last} UTC : {now.count()} zones, {now.filter('alert').count()} alertes")


STEPS = {"train": train, "evaluate": evaluate_run, "promote": promote}

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=[*STEPS, "forecast"])
    ap.add_argument("run", nargs="?")
    a = ap.parse_args()
    if a.step != "forecast" and not a.run:
        ap.error("nom de campagne requis")
    session = sp.get_spark(f"daily-{a.step}", shuffle=64)
    try:
        forecast(session) if a.step == "forecast" else STEPS[a.step](session, a.run)
    finally:
        session.stop()
