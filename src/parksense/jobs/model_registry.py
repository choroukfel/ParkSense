"""Publier une campagne MLlib terminée dans MLflow puis recharger sa version vérifiée."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import mlflow
import pyspark
from mlflow import MlflowClient
from mlflow.models import Model
from pyspark.ml import PipelineModel
from pyspark.ml.classification import GBTClassificationModel
from pyspark.ml.feature import VectorAssembler

from parksense.config import EXPERIMENT, HORIZON_MINUTES, MODEL_ALIAS, MODEL_NAME, table
from parksense.features import FEATURE_COLUMNS
from parksense.jobs.measure_drift import demo_scores
from parksense.jobs.prepare_training import training_path


def load_version(client, version, name=MODEL_NAME):
    """Le numéro de version fige à la fois les arbres, les variables et le seuil."""
    entry = client.get_model_version(name, str(version))
    uri = client.get_model_version_download_uri(name, str(version))
    with TemporaryDirectory() as folder:
        path = Path(mlflow.artifacts.download_artifacts(artifact_uri=uri, dst_path=folder))
        contract = json.loads((path / "contract.json").read_text())
        if contract["features"] != FEATURE_COLUMNS or contract["horizon"] != HORIZON_MINUTES:
            raise ValueError("Variables ou horizon incompatibles avec le modèle enregistré")
        pipeline = PipelineModel.load(str(path / "sparkml"))
    return pipeline, contract["threshold"], entry.run_id


def log_pipeline(pipeline, threshold, run_id):
    """Déposer dans le run actif le pipeline Spark et son contrat, au format attendu par load_version."""
    with TemporaryDirectory() as temp:
        pipeline.write().save(temp + "/sparkml")
        spec = Model(run_id=run_id, artifact_path="model")
        spec.add_flavor("spark", pyspark_version=pyspark.__version__, model_data="sparkml")
        spec.save(temp + "/MLmodel")
        contract = dict(features=FEATURE_COLUMNS, horizon=HORIZON_MINUTES, threshold=threshold)
        Path(temp, "contract.json").write_text(json.dumps(contract))
        mlflow.log_artifacts(temp, artifact_path="model")
    return mlflow.get_artifact_uri("model")


def log_campaign(spark, folder, report):
    """Importer les mesures historiques, sans prétendre avoir réentraîné les modèles."""
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name=report["run"], tags={"origin": "archive-import"}) as parent:
        mlflow.log_params({"train": "2019-01/09", "validation": "2019-10", "test": "2019-11",
                           "selected": report["selected"], "threshold": report["threshold"],
                           "features": FEATURE_COLUMNS, "horizon_minutes": HORIZON_MINUTES})
        source = Path(training_path(report["run"], "source.json"))
        if source.exists():
            mlflow.log_artifact(str(source))
            mlflow.log_param("silver_version", json.loads(source.read_text())["version"])
        for name, values in report["validation"].items():
            # Un enfant par variante et un pour la persistance, comparables dans l'interface.
            with mlflow.start_run(run_name=name, nested=True):
                mlflow.log_param("method", name)
                mlflow.log_metrics(values)
        for name, values in report["test"].items():
            mlflow.log_metrics({f"test.{name}.{key}": value for key, value in values.items()})
        for filename in ("results.json", "drift.json"):
            mlflow.log_artifact(str(folder / filename))

        # MLflow skinny transporte le dossier Spark natif. Le Pipeline contient aussi
        # l'assembleur pour empêcher un changement silencieux de l'ordre des variables.
        tree = GBTClassificationModel.load(str(folder / report["selected"]))
        pipeline = PipelineModel([VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features"), tree])
        return parent.info.run_id, log_pipeline(pipeline, report["threshold"], parent.info.run_id)


def publish(spark, run):
    # Règles de nommage communes aux fichiers d'entraînement et au registre.
    training_path(run, "train")
    folder = Path(table("silver", f"models_2019/{run}"))
    report = json.loads((folder / "results.json").read_text())
    drift = json.loads((folder / "drift.json").read_text())
    if (report["features"] != FEATURE_COLUMNS or not report["selected"].startswith("gbt_")
            or report["run"] != run or drift["run"] != run or drift["threshold"] != report["threshold"]):
        raise ValueError("Campagne GBT incohérente")
    client = MlflowClient()
    if not client.search_registered_models(filter_string=f"name = '{MODEL_NAME}'"):
        client.create_registered_model(MODEL_NAME)
    # Une campagne est immuable. Une relance vérifie la version déjà créée.
    versions = client.search_model_versions(f"name = '{MODEL_NAME}'")
    entry = next((v for v in versions if v.tags.get("campaign") == run), None)
    if entry is None:
        run_id, uri = log_campaign(spark, folder, report)
        entry = client.create_model_version(MODEL_NAME, uri, run_id, tags={"campaign": run})
    pipeline, threshold, run_id = load_version(client, entry.version)
    scores = demo_scores(spark, pipeline.stages[1], pipeline.stages[0])
    if threshold != report["threshold"] or len(scores) != len(drift["demo"]) or any(
            abs(a-b) > 1e-10 for a, b in zip(scores, drift["demo"])):
        raise ValueError("Le rechargement ne reproduit pas les scores de référence")
    # L'alias n'est attribué qu'après comparaison de toutes les situations de la démo.
    client.set_registered_model_alias(MODEL_NAME, MODEL_ALIAS, entry.version)
    print(MODEL_NAME, entry.version, MODEL_ALIAS, run_id, len(scores), "scores vérifiés")


if __name__ == "__main__":
    from parksense import spark as sp

    parser = argparse.ArgumentParser()
    parser.add_argument("run", nargs="?", default="riyadh-01")
    args = parser.parse_args()
    session = sp.get_spark("model-registry", shuffle=4)
    try:
        publish(session, args.run)
    finally:
        session.stop()
