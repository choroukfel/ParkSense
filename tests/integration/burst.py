"""Renvoie 40 fois le même relevé réel : charge pour les tests de panne et de doublons, sans donnée inventée."""
from datetime import datetime, timezone

from confluent_kafka import Producer

from parksense.config import KAFKA
from parksense.jobs.live_sensors import fetch, messages, publish

batch = messages(fetch(), datetime.now(timezone.utc))
producer = Producer({"bootstrap.servers": KAFKA, "compression.type": "zstd"})
for _ in range(40):
    publish(producer, batch)
print(f"{len(batch) * 40:,} messages envoyés, {len(batch):,} relevés distincts")
