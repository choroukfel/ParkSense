"""Contrôle de bout en bout : chaque couche est comparée à sa source. Code retour 1 si un contrôle échoue.

    docker compose run --rm batch python -m parksense.jobs.check_pipeline
"""
import sys

from confluent_kafka import Consumer, TopicPartition
from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import KAFKA, REFERENCES, TOPIC_SENSORS, table

results = []


def check(name: str, ok: bool, detail: str) -> None:
    results.append(ok)
    print(f"[{'OK' if ok else 'ÉCHEC'}] {name} : {detail}", flush=True)


def kafka_end(topic: str) -> int:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "check"})
    parts = c.list_topics(topic, timeout=20).topics[topic].partitions
    end = sum(c.get_watermark_offsets(TopicPartition(topic, p), timeout=20)[1] for p in parts)
    c.close()
    return end


def main() -> None:
    spark = sp.get_spark("check", shuffle=8)
    b = lambda n: sp.read(spark, table("bronze", n))
    s = lambda n: sp.read(spark, table("silver", n))

    # 1. Kafka -> Bronze : ni perte ni doublon (les offsets sont relevés AVANT de compter Bronze)
    for name, topics in (("sensors_stream", [TOPIC_SENSORS]),
                         ("reference", [f"parking.reference.{r}" for r in REFERENCES])):
        r = b(name).agg(F.count("*").alias("n"), F.countDistinct("topic", "partition", "offset").alias("d")).first()
        per = b(name).groupBy("topic", "partition").agg((F.max("offset") - F.min("offset") + 1 - F.count("*")).alias("gap"))
        gaps = per.agg(F.sum("gap")).first()[0] or 0
        end = sum(kafka_end(t) for t in topics)
        check(f"Bronze {name}", r.n == r.d and gaps == 0, f"{r.n:,} messages, {r.n - r.d} doublon, {gaps} trou d'offset, "
                                                         f"{end - r.n:,} en attente dans Kafka")

    # 2. Règles de Silver (dernière semaine pour l'unicité : le contrôle par lot couvre le reste)
    last = s("sensors").agg(F.max("event_date")).first()[0]
    recent = s("sensors").filter(F.col("event_date") > F.date_sub(F.lit(last), 7))
    r = recent.agg(F.count("*").alias("n"), F.countDistinct("kerbside_id", "observed_at").alias("d")).first()
    check("Unicité (place, horodatage)", r.n == r.d, f"{r.n:,} lignes sur 7 jours, {r.n - r.d} doublon")

    # 3. Flux : chaque ligne contrôlée est soit en Silver, soit en quarantaine (relevés déjà connus compris)
    if s("quality_runs").filter("batch LIKE 'flux-%'").count():
        seen = (s("quality_runs").filter("batch LIKE 'flux-%'").groupBy("batch").agg(F.max("total").alias("n"))
                .agg(F.sum("n")).first()[0])
        kept = s("sensors").count()
        out = s("quarantine_sensors")
        again = out.filter(F.array_contains("reject_reasons", "deja_en_silver")).count()
        n_out = out.count()
        check("Flux : Silver + quarantaine = lignes contrôlées", kept + n_out == seen,
              f"{kept:,} + {n_out:,} (dont {again:,} relevés déjà connus) = {kept + n_out:,} pour {seen:,}")

    # 4. Traçabilité : chaque ligne garde sa source et son heure d'ingestion
    missing = {}
    for layer, names in (("bronze", ["sensors_stream", "reference"]),
                         ("silver", ["sensors", "quarantine_sensors", "dim_bay", "dim_zone",
                                     "dim_restriction", "dim_calendar", "dim_weather"])):
        for name in names:
            df = sp.read(spark, table(layer, name))
            source = "source" if "source" in df.columns and "_source" not in df.columns else "_source"
            missing[name] = (df.filter(F.col(source).isNull() | F.col("_ingested_at").isNull()).count()
                             if {source, "_ingested_at"} <= set(df.columns) else -1)
    bad = {k: v for k, v in missing.items() if v}
    check("Source et heure d'ingestion sur chaque ligne", not bad, f"{len(missing)} tables vérifiées, écarts : {bad or 'aucun'}")

    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
