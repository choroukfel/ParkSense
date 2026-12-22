"""Contrôles et amendes simulés dans PostgreSQL, captés ensuite par Debezium.

    python -m parksense.jobs.generate_fines              -> charge initiale (FINES_ROWS lignes)
    python -m parksense.jobs.generate_fines --live 30    -> 30 s d'INSERT, UPDATE et DELETE pour montrer le CDC

Plaques et matricules sont fictifs (Faker). Les montants sont une hypothèse, en dollars australiens.
"""
import argparse
import csv
import io
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import psycopg2
from faker import Faker

from parksense.config import FINES_ROWS, HISTORY_DAYS, OPS_DSN

OFFENCES = [("Durée autorisée dépassée", 99.0, 0.55), ("Paiement absent ou expiré", 99.0, 0.27),
            ("Stationnement en zone de livraison", 198.0, 0.10), ("Emplacement réservé PMR", 198.0, 0.03),
            ("Arrêt interdit", 198.0, 0.05)]
DIRTY = 0.001


def bay_ids() -> list[int]:
    path = Path(os.getenv("REFERENCE_DIR", "/app/data/reference")) / "bays.csv"
    with path.open(encoding="utf-8") as f:
        return [int(r["kerbside_id"]) for r in csv.DictReader(f) if r["zone_id"]]


def initial_load(cur, n: int) -> None:
    cur.execute("SELECT count(*) FROM public.fines")
    if cur.fetchone()[0]:
        print("Des amendes existent déjà : rien n'est rechargé.")
        return
    fake = Faker("en_AU")
    Faker.seed(42)
    rng = np.random.default_rng(42)
    plates = np.array([fake.unique.bothify("#??-#??").upper() for _ in range(min(200_000, max(n // 5, 10)))])
    officers = np.array([f"AGT-{i:04d}" for i in rng.choice(9000, 80, replace=False) + 1000])
    bays = np.array(bay_ids())
    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    hours = np.arange(24)
    # Contrôles de 7 h à 22 h heure de Melbourne, soit 20 h -> 11 h UTC en heure d'été
    weight = np.where((hours >= 20) | (hours < 11), 1.0, 0.03)
    day = rng.integers(1, HISTORY_DAYS + 1, n)
    hour = rng.choice(24, n, p=weight / weight.sum())
    second = rng.integers(0, 3600, n)
    kind = rng.choice(len(OFFENCES), n, p=[o[2] for o in OFFENCES])
    # Quelques rues concentrent les contrôles : poids de Zipf sur les places
    bay_w = 1 / np.arange(1, len(bays) + 1) ** 0.4
    bay = rng.permutation(bays)[rng.choice(len(bays), n, p=bay_w / bay_w.sum())]
    amount = np.array([o[1] for o in OFFENCES])[kind]
    k = int(n * DIRTY)
    bad = rng.choice(n, 2 * k, replace=False)
    amount[bad[:k]] *= -1
    bay[bad[k:]] += 900_000
    plate, officer = plates[rng.integers(0, len(plates), n)], officers[rng.integers(0, len(officers), n)]
    for lo in range(0, n, 100_000):
        buf = io.StringIO()
        w = csv.writer(buf)
        for i in range(lo, min(lo + 100_000, n)):
            at = end - timedelta(days=int(day[i])) + timedelta(hours=int(hour[i]), seconds=int(second[i]))
            w.writerow([plate[i], bay[i], at.isoformat(), OFFENCES[kind[i]][0], amount[i], officer[i]])
        buf.seek(0)
        cur.copy_expert("COPY public.fines (license_plate, kerbside_id, issued_at, offence, amount_aud, officer_id) "
                        "FROM STDIN CSV", buf)
    print(f"{n:,} amendes chargées, dont {k} montants négatifs et {k} places inconnues injectés.")


def live(cur, seconds: int) -> None:
    fake, bays, counts = Faker("en_AU"), bay_ids(), {"insert": 0, "update": 0, "delete": 0}
    stop = time.time() + seconds
    while time.time() < stop:
        action = random.choices(["insert", "update", "delete"], [0.75, 0.2, 0.05])[0]
        if action == "insert":
            label, amount, _ = random.choice(OFFENCES)
            cur.execute("INSERT INTO public.fines (license_plate, kerbside_id, issued_at, offence, amount_aud, officer_id) "
                        "VALUES (%s, %s, now(), %s, %s, %s)",
                        (fake.bothify("#??-#??").upper(), random.choice(bays), label, amount, f"AGT-{random.randint(1000, 9999)}"))
        else:
            cur.execute("SELECT fine_id FROM public.fines ORDER BY fine_id DESC LIMIT 1 OFFSET %s", (random.randint(0, 500),))
            if not (row := cur.fetchone()):
                continue
            if action == "update":   # réclamation acceptée : montant réduit de moitié
                cur.execute("UPDATE public.fines SET amount_aud = round(amount_aud / 2, 2), updated_at = now() WHERE fine_id = %s", row)
            else:
                cur.execute("DELETE FROM public.fines WHERE fine_id = %s", row)
        counts[action] += 1
        time.sleep(0.2)
    print("CDC :", counts)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=FINES_ROWS)
    ap.add_argument("--live", type=int, default=0, metavar="SECONDES")
    a = ap.parse_args()
    conn = psycopg2.connect(**OPS_DSN)
    conn.autocommit = bool(a.live)
    with conn.cursor() as c:
        live(c, a.live) if a.live else initial_load(c, a.rows)
    conn.commit()
