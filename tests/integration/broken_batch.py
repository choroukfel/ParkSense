"""Publie des relevés au statut illisible : simule une source cassée, que Great Expectations doit refuser."""
import json
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from parksense.config import KAFKA, TOPIC_SENSORS

producer = Producer({"bootstrap.servers": KAFKA})
start = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=1, seconds=17)
for i in range(20_000):
    at = (start - timedelta(seconds=i)).isoformat()
    producer.produce(TOPIC_SENSORS, key="5691", value=json.dumps({
        "lastupdated": at, "status_timestamp": at, "zone_number": None, "status_description": "###",
        "kerbsideid": "5691", "location": {"lon": 144.95633, "lat": -37.814096}, "observed_at": at, "source": "test_casse"}))
    producer.poll(0)
producer.flush()
print("20 000 relevés cassés publiés")
