"""Kafka -> Bronze Delta, en continu. Message brut conservé tel quel, avec sa position Kafka et son heure d'arrivée.

Exactement une fois : le checkpoint retient les offsets lus et Delta valide chaque micro-lot en une transaction.
Après un arrêt brutal, le lot interrompu est rejoué sans perte ni doublon.

    python -m parksense.jobs.stream_bronze          -> en continu (service `bronze-stream`)
    python -m parksense.jobs.stream_bronze --once   -> traite ce qui attend dans Kafka puis s'arrête (batch, Airflow)
"""
import json
import os
import sys
from datetime import datetime, timezone

from prometheus_client import Counter, Gauge, start_http_server
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from parksense import spark as sp
from parksense.config import KAFKA, REFERENCES, TOPIC_FINES, TOPIC_SENSORS, table

QUERIES = {"sensors_stream": TOPIC_SENSORS, "fines_cdc": TOPIC_FINES,
           "reference": ",".join(f"parking.reference.{r}" for r in REFERENCES)}
ROWS = Counter("parksense_bronze_rows_total", "Lignes écrites en Bronze", ["table"])
LAG = Gauge("parksense_bronze_lag_messages", "Retard de la partition Kafka la plus en retard, en messages", ["table"])
LAST = Gauge("parksense_bronze_last_batch_timestamp_seconds", "Fin du dernier micro-lot", ["table"])
CHANGE = Gauge("parksense_sensor_last_status_change_timestamp_seconds",
               "Dernier changement d'état reçu : mesure la vraie fraîcheur, `lastupdated` avance même flux gelé")


class Metrics(StreamingQueryListener):
    def onQueryStarted(self, event): ...
    def onQueryIdle(self, event): ...
    def onQueryTerminated(self, event): ...

    def onQueryProgress(self, event):
        p = event.progress
        ROWS.labels(p.name).inc(max(p.numInputRows, 0))
        LAST.labels(p.name).set(datetime.now(timezone.utc).timestamp())
        LAG.labels(p.name).set(sum(float(s.metrics.get("maxOffsetsBehindLatest") or 0) for s in p.sources))
        seen = p.observedMetrics.get("freshness")
        if seen and seen["last_change"]:
            CHANGE.set(datetime.fromisoformat(seen["last_change"]).timestamp())


def kafka_stream(spark: SparkSession, topics: str) -> DataFrame:
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", topics)
            .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 400_000)
            # true : si Kafka a purgé des messages jamais lus (plus de 7 jours d'arrêt), le job le dit au lieu de les ignorer
            .option("failOnDataLoss", os.getenv("KAFKA_FAIL_ON_DATA_LOSS", "true")).load())


def to_bronze(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset", F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("_ingested_at"), F.concat(F.lit("kafka:"), "topic").alias("_source"),
        F.to_date(F.current_timestamp()).alias("ingest_date"))


def start(spark: SparkSession, name: str, topics: str, once: bool):
    df = to_bronze(kafka_stream(spark, topics))
    if name == "sensors_stream":
        df = df.observe("freshness", F.max(F.get_json_object("value", "$.status_timestamp")).alias("last_change"))
    writer = (df.writeStream.format("delta").queryName(name).outputMode("append").partitionBy("ingest_date")
              .option("checkpointLocation", table("_checkpoints", f"bronze_{name}")))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="20 seconds")
    return writer.start(table("bronze", name))


def main() -> None:
    once = "--once" in sys.argv
    spark = sp.get_spark("bronze-stream", shuffle=4)
    if not once:
        start_http_server(9108)
        spark.streams.addListener(Metrics())
    queries = [start(spark, n, t, once) for n, t in QUERIES.items()]
    if once:
        for q in queries:
            q.awaitTermination()
            print(json.dumps({"table": q.name, "lignes": sum(p["numInputRows"] for p in q.recentProgress)}))
    else:
        spark.streams.awaitAnyTermination()      # une requête tombée arrête le service, que Docker relance


if __name__ == "__main__":
    main()
