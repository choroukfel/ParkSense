"""Génère l'historique d'occupation, un fichier Parquet par jour, au format de l'API de Melbourne.

Simulation reproductible pour tester la chaîne. L'archive d'événements 2019 est distincte (voir docs/ANALYTICS.md).
Ce qui est réel : les 6 324 capteurs, leurs positions, zones et panneaux, la météo, les jours fériés, le niveau
d'occupation de chaque zone et la liste des capteurs dormants (photo de l'API, data/reference/snapshot.csv).
Ce qui est une hypothèse : la forme des profils horaires et l'ampleur des effets météo, fériés et aléatoires.

Modèle : chaque place est une chaîne de Markov libre/occupée. La probabilité de départ dépend de la durée de
stationnement moyenne, celle d'arrivée est réglée pour que la zone tende vers son occupation cible.

Un taux connu de lignes sales est injecté et compté dans _manifest.json : les contrôles qualité doivent
retrouver exactement ces lignes en quarantaine.

    python -m parksense.jobs.generate_history [--days 84] [--step 5] [--end 2026-12-22]
"""
import argparse
import csv
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from parksense.config import HISTORY_DAYS, HISTORY_STEP, LAKE, SENSOR_ACTIVE_DAYS, TZ
from parksense.spark import ensure_layers

UTC = timezone.utc
DIRTY_RATE = 0.0002          # par type d'anomalie et par jour
PRESENT, FREE = "Present", "Unoccupied"
REFERENCE = Path(os.getenv("REFERENCE_DIR", "/app/data/reference"))


def rows(name: str) -> list[dict]:
    with (REFERENCE / f"{name}.csv").open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def bump(h: np.ndarray, center: float, width: float) -> np.ndarray:
    d = np.minimum(np.abs(h - center), 24 - np.abs(h - center))
    return np.exp(-0.5 * (d / width) ** 2)


def profile(kind: str, hour: np.ndarray, weekend: np.ndarray, friday_sat: np.ndarray) -> np.ndarray:
    """Écart (en logit) à l'occupation moyenne, selon l'usage dominant du quartier."""
    if kind == "bureaux":
        week = 2.6 * bump(hour, 12.5, 3.2) + 0.9 * bump(hour, 18.5, 1.8) - 1.6
        rest = 1.6 * bump(hour, 14, 3.5) + 0.9 * bump(hour, 19.5, 2.0) - 1.5
    elif kind == "soiree":
        week = 1.5 * bump(hour, 13, 2.5) + 2.3 * bump(hour, 19.5, 2.2) - 1.4
        rest = 1.7 * bump(hour, 13, 2.8) + 2.4 * bump(hour, 20, 2.4) - 1.2
    else:  # résidentiel : plein la nuit, creux en journée
        week = 1.3 * bump(hour, 22, 4.5) + 0.8 * bump(hour, 10, 2.5) - 0.7
        rest = 1.2 * bump(hour, 21, 5.0) + 0.6 * bump(hour, 11, 3.0) - 0.5
    return np.where(weekend, rest, week) + (0.5 * friday_sat * bump(hour, 20.5, 2) if kind != "residentiel" else 0)


KIND = {"Melbourne (CBD)": "bureaux", "Docklands": "bureaux", "East Melbourne": "bureaux",
        "Southbank": "soiree", "Carlton": "soiree", "South Yarra": "soiree"}


def ar1(rng, n_steps: int, n_series: int, rho: float, sigma: float) -> np.ndarray:
    """Bruit autocorrélé : les écarts au profil persistent, comme de vraies perturbations de trafic."""
    out = np.empty((n_steps, n_series), np.float32)
    x = rng.normal(0, sigma, n_series)
    k = sigma * np.sqrt(1 - rho ** 2)
    for i in range(n_steps):
        x = rho * x + rng.normal(0, k, n_series)
        out[i] = x
    return out


def zone_targets(rng, zones, bays, snap, times_utc, step) -> np.ndarray:
    """Occupation cible par (pas de temps, zone), calée sur la photo réelle des capteurs."""
    local = [t.astimezone(ZoneInfo(TZ)) for t in times_utc]
    hour = np.array([t.hour + t.minute / 60 for t in local])
    holidays = {r["date"] for r in rows("calendar") if r["is_holiday"] == "1"}
    weekend = np.array([t.weekday() >= 5 or t.date().isoformat() in holidays for t in local])
    fri_sat = np.array([t.weekday() in (4, 5) for t in local])
    rain = {r["hour_utc"][:13]: float(r["rain_mm"] or 0) for r in rows("weather")}
    wet = np.array([min(rain.get(t.strftime("%Y-%m-%dT%H"), 0.0), 4.0) for t in times_utc])

    meta = json.loads((REFERENCE / "snapshot_meta.json").read_text())
    ref = datetime.fromisoformat(meta["last_status_change"]).astimezone(ZoneInfo(TZ))
    ref_args = (np.array([ref.hour + ref.minute / 60]), np.array([ref.weekday() >= 5]), np.array([ref.weekday() in (4, 5)]))

    areas = sorted({z["area"] for z in zones})
    rho = np.exp(-step / 180)
    area_noise = ar1(rng, len(times_utc), len(areas), rho, 0.30)
    zone_noise = ar1(rng, len(times_utc), len(zones), np.exp(-step / 90), 0.45)
    active_occ = [o for o, active in snap.values() if active]
    mean = sum(active_occ) / len(active_occ)
    by_zone: dict[str, list[int]] = {}
    for b in bays:
        occ, active = snap[b["kerbside_id"]]
        if active:
            by_zone.setdefault(b["zone_id"], []).append(occ)

    p = np.empty((len(times_utc), len(zones)), np.float32)
    for j, z in enumerate(zones):
        seen = by_zone.get(z["zone_id"], [])
        level = (sum(seen) + 4 * mean) / (len(seen) + 4)    # lissage bayésien : peu de capteurs = proche de la moyenne
        kind = KIND.get(z["area"], "residentiel")
        base = np.log(level / (1 - level)) - profile(kind, *ref_args)[0]
        logit = (base + profile(kind, hour, weekend, fri_sat) + area_noise[:, areas.index(z["area"])]
                 + zone_noise[:, j] + (0.12 if kind != "residentiel" else -0.03) * wet)
        p[:, j] = 1 / (1 + np.exp(-logit))
    return np.clip(p, 0.02, 0.985)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=HISTORY_DAYS)
    ap.add_argument("--step", type=int, default=HISTORY_STEP, help="minutes entre deux relevés")
    ap.add_argument("--end", default=datetime.now(UTC).date().isoformat(), help="fin exclue (UTC)")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    ensure_layers()
    out = Path(LAKE) / "landing" / "sensors_history"
    if out.exists():
        return print(f"{out} existe déjà : historique conservé (docker compose down -v pour repartir de zéro).")
    tmp = out.with_name("_sensors_history_tmp")
    if tmp.exists():
        import shutil
        shutil.rmtree(tmp)                       # reste d'une génération interrompue

    rng = np.random.default_rng(a.seed)
    bays, zones = rows("bays"), rows("zones")
    active_limit = SENSOR_ACTIVE_DAYS * 1440
    snap = {r["kerbside_id"]: (int(r["occupied"]), int(r["minutes_since_change"]) <= active_limit) for r in rows("snapshot")}
    stay_of_zone: dict[str, int] = {}
    for r in rows("restrictions"):
        stay_of_zone[r["zone_id"]] = min(stay_of_zone.get(r["zone_id"], 480), int(r["max_stay_minutes"]))

    end = datetime.fromisoformat(a.end).replace(tzinfo=UTC)
    start = end - timedelta(days=a.days)
    per_day = 1440 // a.step
    times = [start + timedelta(minutes=a.step * i) for i in range(a.days * per_day)]
    epoch = np.array([int(t.timestamp()) for t in times], np.int64)
    target = zone_targets(rng, zones, bays, snap, times, a.step)

    zone_index = {z["zone_id"]: j for j, z in enumerate(zones)}
    zi = np.array([zone_index.get(b["zone_id"], -1) for b in bays])
    n = len(bays)
    ids = np.array([int(b["kerbside_id"]) for b in bays], np.int32)
    lat, lon = (np.array([float(b[c]) for b in bays]) for c in ("lat", "lon"))
    active = np.array([snap[b["kerbside_id"]][1] for b in bays])
    # Stationnement moyen = 55 % de la durée autorisée : ~16 % des séjours dépassent alors la limite
    stay_day = np.array([0.55 * min(stay_of_zone.get(b["zone_id"], 240), 240) for b in bays])
    hour_local = np.array([t.astimezone(ZoneInfo(TZ)).hour for t in times])

    state = np.array([snap[b["kerbside_id"]][0] for b in bays], bool)
    since = np.where(active, epoch[0] - rng.integers(60, 7200, n), epoch[0] - rng.integers(8, 500, n) * 86400)
    zone_col = pa.array([int(b["zone_id"]) if b["zone_id"] else None for b in bays], pa.int32())
    manifest = {"days": a.days, "step_minutes": a.step, "start": start.isoformat(), "end": end.isoformat(),
                "sensors": n, "dormant_sensors": int((~active).sum()), "rows": 0,
                "dirty": {k: 0 for k in ("status_invalide", "hors_perimetre", "horodatage_futur", "place_inconnue", "doublon")}}

    for d in range(a.days):
        occ, chg = np.empty((per_day, n), bool), np.empty((per_day, n), np.int64)
        for s in range(per_day):
            i = d * per_day + s
            night = hour_local[i] >= 22 or hour_local[i] < 6
            leave = 1 - np.exp(-a.step / (np.maximum(stay_day, 300) if night else stay_day))
            goal = np.where(zi >= 0, target[i, zi], 0.5)
            arrive = np.minimum(leave * goal / (1 - goal), 0.95)
            flip = active & (rng.random(n) < np.where(state, leave, arrive))
            state = state ^ flip
            since = np.where(flip, epoch[i] - rng.integers(0, a.step * 60, n), since)
            occ[s], chg[s] = state, since
        # Tri par place puis par heure : les colonnes se compressent presque entièrement (RLE)
        bay_pos = np.repeat(np.arange(n), per_day)
        obs = np.tile(epoch[d * per_day:(d + 1) * per_day], n)
        occ, chg = occ.T.ravel(), chg.T.ravel()
        size, k = len(obs), max(1, int(len(obs) * DIRTY_RATE))
        bad = rng.choice(size, 5 * k, replace=False).reshape(5, k)
        status = np.where(occ, 0, 1).astype(np.int8)
        status[bad[0]] = 2
        la, lo = lat[bay_pos], lon[bay_pos]
        la[bad[1]], lo[bad[1]] = 0.0, 0.0
        obs[bad[2]] += 400 * 86400
        kid = ids[bay_pos]
        kid[bad[3]] += 900_000
        order = np.sort(np.concatenate([np.arange(size), bad[4]]))         # doublons exacts
        ts = lambda x: pa.array(x[order] * 1_000_000, pa.timestamp("us", tz="UTC"))
        t = pa.table({
            "kerbsideid": pa.array(kid[order]),
            "zone_number": zone_col.take(pa.array(bay_pos[order])),
            "status_description": pa.DictionaryArray.from_arrays(status[order], [PRESENT, FREE, "Inconnu"]).cast(pa.string()),
            "status_timestamp": ts(chg), "lastupdated": ts(obs), "observed_at": ts(obs),
            "lat": la[order], "lon": lo[order]})
        day = (start + timedelta(days=d)).date().isoformat()
        folder = tmp / f"landing_date={day}"
        folder.mkdir(parents=True)
        pq.write_table(t, folder / "part-0.parquet", compression="zstd", row_group_size=500_000)
        manifest["rows"] += t.num_rows
        for key in manifest["dirty"]:
            manifest["dirty"][key] += k
        if d % 14 == 13 or d == a.days - 1:
            print(f"{day} : {manifest['rows']:,} relevés, occupation {occ.mean():.1%}", flush=True)
    (tmp / "_manifest.json").write_text(json.dumps(manifest, indent=1))
    tmp.rename(out)
    print(json.dumps(manifest))


if __name__ == "__main__":
    main()
