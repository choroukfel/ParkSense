"""Construit les fichiers de référence à partir de sources réelles et publiques.

Sources : open data de la ville de Melbourne (capteurs, places, zones, panneaux, quartiers CLUE),
Open-Meteo (météo horaire), jours fériés officiels de l'État de Victoria (paquet `holidays`).
Seul le tarif est une hypothèse : la ville ne le publie plus dans ces jeux de données.

    python -m parksense.jobs.prepare_reference [dossier_de_sortie]
"""
import csv
import io
import json
import math
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

API = "https://data.melbourne.vic.gov.au/api/explore/v2.1/catalog/datasets"
CBD = (-37.8136, 144.9631)


def dataset(name: str) -> list[dict]:
    r = requests.get(f"{API}/{name}/exports/csv", params={"delimiter": ","}, timeout=120)
    r.raise_for_status()
    return list(csv.DictReader(io.StringIO(r.content.decode("utf-8-sig"))))


def clean(text: str) -> str:
    """Les fichiers sont lus ligne à ligne par Kafka Connect : ni virgule ni guillemet dans les champs."""
    return re.sub(r'[,"\s]+', " ", text or "").strip()


def parse_restriction(code: str) -> tuple[str, int, float]:
    """Code de panneau -> (type, durée max en minutes, tarif AUD/h).

    MP2P = payant 2 h, 2P = gratuit limité 2 h, LZ30 = livraison 30 min, QP = quart d'heure, PP = payant sans limite.
    """
    code = code.upper().strip()
    metered = code.startswith(("MP", "PP"))
    if m := re.fullmatch(r"LZ(\d+)", code):
        return "livraison", int(m[1]), 0.0
    if code == "SP":
        return "autre", 480, 0.0
    if code == "PP":
        return "payant", 480, 4.0
    if code == "QP":
        return "gratuit_limite", 15, 0.0
    if m := re.fullmatch(r"FP(\d+)", code):
        return "gratuit_limite", int(m[1]), 0.0
    if code.startswith("DP") and (m := re.search(r"(\d+)P$", code)):
        return "pmr", int(m[1]) * 60, 0.0
    if m := re.search(r"(\d+)P$", code):
        return ("payant" if metered else "gratuit_limite"), int(m[1]) * 60, (7.0 if metered else 0.0)
    return "autre", 480, 0.0


def in_ring(lat: float, lon: float, ring: list) -> bool:
    inside = False
    for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]):
        if (y1 > lat) != (y2 > lat) and lon < (x2 - x1) * (lat - y1) / (y2 - y1) + x1:
            inside = not inside
    return inside


def load_areas() -> list[tuple[str, list]]:
    r = requests.get(f"{API}/small-areas-for-census-of-land-use-and-employment-clue/exports/json", timeout=60)
    r.raise_for_status()
    out = []
    for a in r.json():
        g = a["geo_shape"]["geometry"]
        polygons = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        out.append((clean(a["featurenam"]), [p[0] for p in polygons]))
    return out


def area_of(lat: float, lon: float, areas) -> str:
    for name, rings in areas:
        if any(in_ring(lat, lon, ring) for ring in rings):
            return name
    return "Hors périmètre CLUE"


def write(path: Path, header: list[str], rows: list[list]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as f:
        f.write(",".join(header) + "\n")
        for r in rows:
            f.write(",".join("" if v is None else str(v) for v in r) + "\n")
    print(f"{path.name:18s} {len(rows):>6} lignes")


def weather_rows(past_days: int = 92) -> list[list]:
    r = requests.get("https://api.open-meteo.com/v1/forecast", timeout=60, params={
        "latitude": CBD[0], "longitude": CBD[1], "hourly": "temperature_2m,precipitation",
        "past_days": past_days, "forecast_days": 3, "timezone": "UTC"})
    r.raise_for_status()
    h = r.json()["hourly"]
    return [[t + ":00Z", temp, rain] for t, temp, rain in zip(h["time"], h["temperature_2m"], h["precipitation"])
            if temp is not None]


def calendar_rows() -> list[list]:
    import holidays
    today = datetime.now(timezone.utc).date()
    vic = holidays.Australia(subdiv="VIC", years=range(today.year - 1, today.year + 2))
    rows, d = [], today - timedelta(days=400)
    while d <= today + timedelta(days=60):
        event = ""
        if d.month == 12 and 26 <= d.day <= 30:
            event = "Boxing Day Test (MCG)"
        elif (d.month, d.day) in ((12, 31), (1, 1)):
            event = "Nouvel An"
        elif d.month == 11 and d.weekday() == 1 and d.day <= 7:
            event = "Melbourne Cup"
        rows.append([d.isoformat(), int(d in vic), clean(vic.get(d) or ""), event])
        d += timedelta(days=1)
    return rows


def main() -> None:
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "data/reference")
    out.mkdir(parents=True, exist_ok=True)
    sensors = dataset("on-street-parking-bay-sensors")
    bays = {b["kerbsideid"]: b for b in dataset("on-street-parking-bays") if b["kerbsideid"]}
    segments = dataset("parking-zones-linked-to-street-segments")
    signs = dataset("sign-plates-located-in-each-parking-zone")
    areas = load_areas()

    zone_street, zone_bounds = defaultdict(Counter), {}
    for s in segments:
        z = int(s["parkingzone"])
        zone_street[z][clean(s["onstreet"])] += 1
        zone_bounds.setdefault(z, (clean(s["streetfrom"]), clean(s["streetto"])))

    # Photo réelle des capteurs : sert de référentiel ET de calibrage du générateur
    bay_rows, zone_points, snapshot = [], defaultdict(list), []
    last_change = max(datetime.fromisoformat(s["status_timestamp"]) for s in sensors)
    for s in sensors:
        lat, lon = (float(v) for v in s["location"].split(","))
        zone = int(s["zone_number"]) if s["zone_number"] else None
        desc = clean(bays.get(s["kerbsideid"], {}).get("roadsegmentdescription", ""))
        street = zone_street[zone].most_common(1)[0][0] if zone and zone_street.get(zone) else desc.split(" between ")[0]
        bay_rows.append([int(s["kerbsideid"]), f"{lat:.6f}", f"{lon:.6f}", zone, street or "Rue inconnue"])
        if zone:
            zone_points[zone].append((lat, lon))
        changed = datetime.fromisoformat(s["status_timestamp"])
        snapshot.append([int(s["kerbsideid"]), int(s["status_description"] == "Present"),
                         int((last_change - changed).total_seconds() // 60)])
    write(out / "bays.csv", ["kerbside_id", "lat", "lon", "zone_id", "street"], sorted(bay_rows))

    zone_rows = []
    for z, pts in sorted(zone_points.items()):
        lat, lon = (sum(p[i] for p in pts) / len(pts) for i in (0, 1))
        street = zone_street[z].most_common(1)[0][0] if zone_street.get(z) else next(
            (b[4] for b in bay_rows if b[3] == z), "Rue inconnue")
        a, b = zone_bounds.get(z, ("", ""))
        km = math.hypot((lat - CBD[0]) * 111.2, (lon - CBD[1]) * 87.8)
        zone_rows.append([z, street, a, b, area_of(lat, lon, areas), f"{lat:.6f}", f"{lon:.6f}", len(pts), f"{km:.3f}"])
    write(out / "zones.csv", ["zone_id", "street", "street_from", "street_to", "area", "lat", "lon",
                              "bay_count", "km_to_cbd"], zone_rows)

    known, rules = set(zone_points), []
    for s in signs:
        z = int(s["parkingzone"])
        if z in known:
            kind, stay, tariff = parse_restriction(s["restriction_display"])
            rules.append([z, s["restriction_days"], s["time_restrictions_start"], s["time_restrictions_finish"],
                          s["restriction_display"], kind, stay, tariff])
    write(out / "restrictions.csv", ["zone_id", "days", "start", "finish", "code", "restriction_type",
                                     "max_stay_minutes", "tariff_aud_h"], sorted(rules))
    write(out / "calendar.csv", ["date", "is_holiday", "holiday_name", "event"], calendar_rows())
    write(out / "weather.csv", ["hour_utc", "temperature_c", "rain_mm"], weather_rows())

    write(out / "snapshot.csv", ["kerbside_id", "occupied", "minutes_since_change"], sorted(snapshot))
    (out / "snapshot_meta.json").write_text(json.dumps({
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "last_status_change": last_change.isoformat(), "sensors": len(sensors)}, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
