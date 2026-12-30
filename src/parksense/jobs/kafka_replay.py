"""Rejouer les instantanés complets de décembre dans un topic séparé des capteurs actuels."""
import argparse
import json
import re
import time
from datetime import date, timezone
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from parksense.config import KAFKA, table
from parksense.jobs.archive_day import period


def replay_topic(day, session):
    # Même journée et même session = même flux. Une nouvelle démo reçoit sa propre identité.
    if period(day) != "replay" or not re.fullmatch(r"[a-z0-9_-]{1,40}", session):
        raise ValueError("Date de décembre 2019 et nom de session simple requis")
    return f"parking.archive.{day}.{session}"


def ensure_topic(topic):
    # Une partition garantit l'ordre des créneaux à l'échelle de cette démonstration.
    # Une partition par zone risquerait de faire avancer le watermark avant les zones lentes.
    admin = AdminClient({"bootstrap.servers": KAFKA})
    spec = NewTopic(topic, 1, 1, config={"retention.ms": "604800000", "compression.type": "zstd"})
    try:
        admin.create_topics([spec], request_timeout=30)[topic].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def publish(day, session, speed):
    if speed < 0:
        raise ValueError("Vitesse négative")
    topic = replay_topic(day, session)
    folder = Path(table("landing", f"archive_messages/{day}"))
    if not folder.exists():
        raise FileNotFoundError(f"Préparer d'abord archive_day et archive_stream pour {day}")
    ensure_topic(topic)
    producer = Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True,
                         "compression.type": "zstd", "linger.ms": 10})
    failures = []

    def delivered(error, message):
        if error:
            failures.append(str(error))

    # L'horloge du rejeu contrôle seulement l'envoi. observed_at reste l'instant UTC d'origine.
    rows = pq.read_table(folder).sort_by([("observed_at", "ascending"), ("zone_id", "ascending")])
    origin = rows["observed_at"][0].as_py()
    start = time.monotonic()
    for row in rows.to_pylist():
        tick = row["observed_at"]
        if speed:
            delay = (tick - origin).total_seconds() / speed - (time.monotonic() - start)
            if delay > 0:
                time.sleep(delay)
        # Le fichier est produit après agrégation de toutes les places d'une zone.
        # Un consommateur ne doit jamais traiter une fraction de zone comme une zone complète.
        row.update(observed_at=tick.replace(tzinfo=timezone.utc).isoformat(), complete=True)
        payload = json.dumps(row, separators=(",", ":"))
        while True:
            try:
                producer.produce(topic, key=row["zone_id"], value=payload, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(.1)
        producer.poll(0)
    if producer.flush(120) or failures:
        raise RuntimeError(f"Livraison Kafka incomplète {failures[:3]}")
    print(topic, rows.num_rows, "messages acquittés")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("--session", default="demo")
    parser.add_argument("--speed", type=float, default=0, help="0 = sans pause, 60 = une minute par seconde")
    args = parser.parse_args()
    publish(args.day, args.session, args.speed)
