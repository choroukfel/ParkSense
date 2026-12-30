"""API des capteurs de Melbourne -> Kafka, un relevé par minute. Même format que le flux NiFi, sans installer NiFi.

    python -m parksense.jobs.live_sensors           en continu (service `capteurs`)
    python -m parksense.jobs.live_sensors --once    un seul relevé

Si NiFi tourne aussi, rien n'est compté deux fois : Silver garde une seule ligne par place et par minute.
"""
import argparse
import json
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

from parksense.config import KAFKA, TOPIC_SENSORS

SOURCE = ("https://data.melbourne.vic.gov.au/api/explore/v2.1/catalog/datasets/"
          "on-street-parking-bay-sensors/exports/json")
FIELDS = ("lastupdated", "status_timestamp", "zone_number", "status_description", "location")


def messages(rows: list[dict], at: datetime) -> list[tuple[str, str]]:
    """Messages (clé, valeur) d'un relevé complet, horodatés à la minute."""
    observed = at.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat()
    return [(str(r["kerbsideid"]), json.dumps(
        {k: r.get(k) for k in FIELDS} | {"kerbsideid": str(r["kerbsideid"]), "observed_at": observed, "source": "melbourne_api"},
        separators=(",", ":"))) for r in rows if r.get("kerbsideid") is not None]


def fetch() -> list[dict]:
    r = requests.get(SOURCE, timeout=(10, 40))
    r.raise_for_status()
    return r.json()


def publish(producer: Producer, batch: list[tuple[str, str]]) -> None:
    failures = []
    for key, value in batch:
        producer.produce(TOPIC_SENSORS, key=key, value=value, on_delivery=lambda e, _m: failures.append(e) if e else None)
        producer.poll(0)
    if producer.flush(60) or failures:
        raise SystemExit(f"Échec d'envoi Kafka : {failures[:1]}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    once = ap.parse_args().once
    producer = Producer({"bootstrap.servers": KAFKA, "compression.type": "zstd", "linger.ms": 50, "enable.idempotence": True})
    while True:
        start = time.time()
        try:
            batch = messages(fetch(), datetime.now(timezone.utc))
        except (requests.RequestException, ValueError) as error:      # panne passagère : on réessaie à la minute suivante
            if once:
                raise SystemExit(f"API de Melbourne injoignable : {error}")
            print(f"API de Melbourne injoignable : {error}", flush=True)
        else:
            publish(producer, batch)
            print(f"{len(batch):,} capteurs envoyés", flush=True)
        if once:
            return
        time.sleep(max(1, 60 - (time.time() - start)))


if __name__ == "__main__":
    main()
