"""Rejoue l'historique dans Kafka : solution de secours quand le flux de Melbourne est en retard.

Les relevés sont recalés sur maintenant par un décalage d'un nombre entier de semaines : un mardi 14 h rejoué
reste un mardi 14 h, donc les motifs horaires gardent leur sens. Aucun horodatage n'est dans le futur.

    python -m parksense.jobs.replay                          -> 75 min d'amorçage, puis 1 relevé par minute en continu
    python -m parksense.jobs.replay --minutes 120 --speed 10 --no-follow   -> 2 h rejouées 10 fois plus vite
    --speed 0 = aussi vite que possible
"""
import argparse
import json
import math
import time
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer

from parksense.config import KAFKA, LAKE, TOPIC_SENSORS

HISTORY = Path(LAKE) / "landing" / "sensors_history"
WEEK = timedelta(days=7)


def iso(t: datetime) -> str:
    return t.astimezone(timezone.utc).isoformat(timespec="seconds")


def week_shift(tick: datetime, history_end: datetime) -> timedelta:
    """Plus petit nombre entier de semaines qui ramène `tick` dans l'historique (borne de fin exclue)."""
    return WEEK * max(0, math.floor((tick - history_end) / WEEK) + 1)


@lru_cache(maxsize=2)
def load_day(day: str):
    return pq.read_table(HISTORY / f"landing_date={day}" / "part-0.parquet", partitioning=None)


@lru_cache(maxsize=2)
def snapshot(source: datetime) -> list[dict]:
    t = load_day(source.date().isoformat())
    return t.filter(pc.equal(t["observed_at"], source)).to_pylist()


def messages(tick: datetime, manifest: dict) -> list[tuple[str, str]]:
    """Messages (clé, valeur) d'un relevé, au même format que ceux publiés par NiFi."""
    step = timedelta(minutes=manifest["step_minutes"])
    shift = week_shift(tick, datetime.fromisoformat(manifest["end"]))
    wanted = tick - shift
    midnight = wanted.replace(hour=0, minute=0, second=0, microsecond=0)
    source = midnight + step * ((wanted - midnight) // step)
    return [(str(r["kerbsideid"]), json.dumps({
        "lastupdated": iso(tick), "status_timestamp": iso(r["status_timestamp"] + shift),
        "zone_number": r["zone_number"], "status_description": r["status_description"],
        "kerbsideid": str(r["kerbsideid"]), "location": {"lon": r["lon"], "lat": r["lat"]},
        "observed_at": iso(tick), "source": "replay"}, separators=(",", ":"))) for r in snapshot(source)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=75, help="minutes passées à rejouer d'abord")
    ap.add_argument("--speed", type=float, default=0, help="facteur d'accélération du rattrapage, 0 = maximum")
    ap.add_argument("--no-follow", action="store_true", help="s'arrêter une fois revenu à maintenant")
    a = ap.parse_args()
    manifest = json.loads((HISTORY / "_manifest.json").read_text())
    producer = Producer({"bootstrap.servers": KAFKA, "compression.type": "zstd", "linger.ms": 50,
                         "enable.idempotence": True, "queue.buffering.max.messages": 200_000})
    failures = []
    on_delivery = lambda err, _msg: failures.append(err) if err else None
    now = lambda: datetime.now(timezone.utc).replace(second=0, microsecond=0)
    tick, sent, began = now() - timedelta(minutes=a.minutes), 0, time.time()
    while True:
        if tick > now():
            if a.no_follow:
                break
            time.sleep(1)
            continue
        t0, catching_up = time.time(), tick < now()
        for key, value in messages(tick, manifest):
            producer.produce(TOPIC_SENSORS, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
        producer.flush()
        if failures:
            raise SystemExit(f"Échec d'envoi Kafka : {failures[0]}")
        if not catching_up or tick.minute % 15 == 0:
            print(f"{iso(tick)} envoyé, total {sent:,} messages ({sent / (time.time() - began):,.0f}/s)", flush=True)
        tick += timedelta(minutes=1)
        if a.speed and catching_up:
            time.sleep(max(0, 60 / a.speed - (time.time() - t0)))
    print(f"Terminé : {sent:,} messages en {time.time() - began:.0f} s")


if __name__ == "__main__":
    main()
