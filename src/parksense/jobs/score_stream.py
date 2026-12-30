"""Kafka → variables communes → GBT enregistré → prévisions Gold en continu."""
import argparse
import json
import time
from datetime import date, datetime
from pathlib import Path

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from mlflow import MlflowClient
from prometheus_client import Gauge, start_http_server
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import KAFKA, HORIZON_MINUTES, MIN_BAYS_PER_ZONE, MODEL_ALIAS, MODEL_NAME, table
from parksense.jobs.archive_stream import SCHEMA, checked_stream, valid_message
from parksense.jobs.kafka_replay import ensure_topic, replay_topic
from parksense.jobs.model_registry import load_version

GOLD = "archive_predictions"


def decode(raw, day):
    # L'offset sert à retrouver le message. L'heure Kafka sert au suivi du retard de lecture.
    # Le watermark se base exclusivement sur observed_at, qui reste en 2019.
    events = raw.select("topic", "partition", "offset", F.col("timestamp").alias("kafka_at"),
                        F.col("key").cast("string").alias("message_key"),
                        F.from_json(F.col("value").cast("string"), SCHEMA + ", complete BOOLEAN").alias("m"))
    events = events.select("*", "m.*").drop("m")
    complete = F.coalesce(F.col("complete") & (F.col("message_key") == F.col("zone_id")), F.lit(False))
    accepted = complete & valid_message(day)
    # Compter séparément messages incomplets et zones valides trop petites pour le ML.
    return (events.observe("input_quality",
                           F.count(F.when(~accepted, 1)).alias("invalid"),
                           F.count(F.when(accepted & (F.col("active_bays") < MIN_BAYS_PER_ZONE), 1)).alias("small"),
                           F.min(F.col("kafka_at").cast("double")).alias("oldest"))
            .filter(accepted))


def predict(rows, pipeline, threshold, version, run_id, session):
    # La colonne prediction par défaut du GBT utilise un autre seuil.
    # On compare explicitement le score de la classe 1 au seuil validé en octobre.
    scored = pipeline.transform(rows).withColumn("score", vector_to_array("probability")[1])
    return scored.select(
        F.to_date("observed_local").alias("replay_day"), F.lit(session).alias("session"),
        "zone_id", "observed_at", "observed_local",
        (F.col("observed_at") + F.expr(f"INTERVAL {HORIZON_MINUTES} MINUTES")).alias("target_at"),
        "active_bays", "occupied_bays", "occupancy_rate", "score", F.lit(threshold).alias("threshold"),
        (F.col("score") >= threshold).alias("alert"), F.lit(str(version)).alias("model_version"),
        F.lit(run_id).alias("run_id"), "topic", "partition", "offset", "kafka_at",
        F.current_timestamp().alias("processed_at"))


def pinned_version(client, state, lateness):
    # Un redémarrage doit utiliser la même version même si l'alias MLflow a évolué.
    # Ce fichier est voisin du checkpoint, jamais à l'intérieur de son journal Spark.
    state.mkdir(parents=True, exist_ok=True)
    path = state / "settings.json"
    if not path.exists():
        entry = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
        temp = state / "settings.tmp"
        temp.write_text(json.dumps(dict(version=entry.version, lateness=lateness)))
        temp.replace(path)
    settings = json.loads(path.read_text())
    if settings["lateness"] != lateness:
        raise ValueError("Changer de session pour modifier la tolérance au retard")
    return settings["version"]


def remaining_messages(admin, topic, progress):
    # Les métriques de Spark peuvent être absentes au premier lot. Lire la borne haute du
    # broker et soustraire l'offset de fin exclusif du lot. La démo utilise une partition.
    end = progress["sources"][0]["endOffset"]
    if isinstance(end, str):
        end = json.loads(end)
    partition = TopicPartition(topic, 0)
    try:
        latest = admin.list_offsets({partition: OffsetSpec.latest()}, request_timeout=5)
        return max(0, latest[partition].result().offset - end[topic]["0"])
    except (KafkaException, KeyError, TypeError, TimeoutError) as exc:
        print("Mesure du retard indisponible", exc, flush=True)
        return -1


def monitor(query, state, topic):
    # La progression Spark décrit uniquement les lots terminés. On conserve les statistiques
    # par numéro de lot pour pouvoir les relire après une interruption du consommateur.
    admin = AdminClient({"bootstrap.servers": KAFKA})
    gauges = {}

    def expose(stats):
        for key, value in stats.items():
            if key not in gauges:
                gauges[key] = Gauge("parksense_scoring_" + key, "Dernier micro-lot Kafka : " + key)
            gauges[key].set(value)

    # Après redémarrage sans nouveaux messages, garder le dernier lot et son horodatage visibles.
    history = list(state.glob("batch-*.json"))
    if history:
        expose(json.loads(max(history, key=lambda p: int(p.stem.split("-")[1])).read_text()))
    last = -1
    while True:
        ended = query.awaitTermination(1)
        for p in query.recentProgress:
            if p["batchId"] <= last or not p["numInputRows"]:
                continue
            last = p["batchId"]
            quality = p.get("observedMetrics", {}).get("input_quality", {})
            output = p.get("observedMetrics", {}).get("output_quality", {})
            # Temps passé dans Kafka avant le démarrage du lot, indépendamment de l'année rejouée.
            began = datetime.fromisoformat(p["timestamp"]).timestamp()
            stats = dict(batch=last, messages=p["numInputRows"], invalid=quality.get("invalid", 0),
                         small=quality.get("small", 0), age_seconds=max(0, began - (quality.get("oldest") or began)),
                         predictions=output.get("predictions", 0), alerts=output.get("alerts", 0),
                         duration_seconds=p["durationMs"].get("triggerExecution", 0)/1000,
                         lag_messages=remaining_messages(admin, topic, p),
                         late=sum(s["numRowsDroppedByWatermark"] for s in p["stateOperators"]),
                         duplicates=sum(s["customMetrics"].get("numDroppedDuplicateRows", 0)
                                        for s in p["stateOperators"]), completed_seconds=time.time())
            print(json.dumps(stats), flush=True)
            expose(stats)
            temp = state / "progress.tmp"
            temp.write_text(json.dumps(stats))
            temp.replace(state / f"batch-{last}.json")
        if ended:
            return


def main(args):
    topic = replay_topic(args.day, args.session)
    ensure_topic(topic)
    state = Path(table("_checkpoints", f"metrics_{topic}"))
    client = MlflowClient()
    version = pinned_version(client, state, args.lateness)
    spark = sp.get_spark("score-archive", shuffle=4)
    try:
        pipeline, threshold, run_id = load_version(client, version)
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
               .option("subscribe", topic).option("startingOffsets", "earliest")
               .option("failOnDataLoss", "true").option("maxOffsetsPerTrigger", 20000).load())
        rows = checked_stream(decode(raw, args.day), args.day, args.lateness)
        results = predict(rows, pipeline, threshold, version, run_id, args.session)
        # Delta utilise l'identité de requête et le numéro du lot pour éviter les doubles écritures.
        writer = (results.observe("output_quality", F.count("*").alias("predictions"),
                                  F.count(F.when(F.col("alert"), 1)).alias("alerts"))
                  .writeStream.format("delta").partitionBy("replay_day").outputMode("append")
                  .option("checkpointLocation", table("_checkpoints", "score_" + topic)))
        writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="10 seconds")
        start_http_server(9110)
        print("Scoring", topic, version, threshold, flush=True)
        monitor(writer.start(table("gold", GOLD)), state, topic)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--session", default="demo")
    parser.add_argument("--lateness", type=int, default=10)
    parser.add_argument("--once", action="store_true", help="Traiter le retard disponible puis quitter")
    main(parser.parse_args())
