"""Recalculer toutes les décisions hors Kafka et vérifier les lignes publiées après reprise."""
import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.ml.classification import GBTClassificationModel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import HORIZON_MINUTES, table
from parksense.features import FEATURE_COLUMNS, features_from_counts
from parksense.jobs.archive_batch import SILVER
from parksense.jobs.kafka_replay import replay_topic
from parksense.jobs.score_stream import GOLD


def check(spark, day, session):
    topic = replay_topic(day, session)
    # Chemin indépendant de MLflow : relire les arbres et le seuil sauvegardés avant publication.
    folder = Path(table("silver", "models_2019/riyadh-01"))
    report = json.loads((folder / "results.json").read_text())
    model = GBTClassificationModel.load(str(folder / report["selected"]))
    counts = sp.read(spark, table("silver", SILVER)).filter(
        (F.col("split") == "replay") & (F.to_date("observed_local") == day))
    rows = VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features").transform(features_from_counts(counts))
    expected = (model.transform(rows).withColumn("score", vector_to_array("probability")[1])
                .withColumn("alert", F.col("score") >= report["threshold"]))
    actual = sp.read(spark, table("gold", GOLD)).filter(
        (F.col("replay_day") == day) & (F.col("session") == session)).cache()
    keys = ["zone_id", "observed_at", "active_bays", "occupied_bays", "score", "alert"]
    # exceptAll conserve les doublons. Vérifier les deux sens détecte ajouts et pertes.
    assert not actual.isEmpty()
    assert expected.select(*keys).exceptAll(actual.select(*keys)).isEmpty()
    assert actual.select(*keys).exceptAll(expected.select(*keys)).isEmpty()
    assert actual.filter((F.col("target_at") != F.col("observed_at") + F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES"))
                         | (F.col("topic") != topic) | (F.col("threshold") != report["threshold"])).isEmpty()
    assert actual.select("run_id", "model_version").distinct().count() == 1
    stats = actual.selectExpr("count(*) predictions", "sum(int(alert)) alerts",
                              "count(distinct zone_id,observed_at) unique_keys",
                              "count(distinct partition,offset) unique_offsets").first()
    assert stats.predictions == stats.unique_keys == stats.unique_offsets
    print(topic, stats, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", type=date.fromisoformat, default=date(2019, 12, 2))
    parser.add_argument("--session", default="demo")
    args = parser.parse_args()
    spark = sp.get_spark("check-kafka", shuffle=8)
    try:
        check(spark, args.day, args.session)
    finally:
        spark.stop()
