"""Traduit les panneaux de stationnement en une grille « zone x jour x heure -> règle en vigueur »."""

DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def parse_days(text: str) -> list[int]:
    """'Mon-Fri' -> [1..5], 'Sat' -> [6] (1 = lundi, 7 = dimanche)."""
    first, _, last = text.strip().partition("-")
    a = DAYS.index(first[:3])
    b = DAYS.index(last[:3]) if last else a
    return [d + 1 for d in (range(a, b + 1) if a <= b else [*range(a, 7), *range(0, b + 1)])]


def _minutes(text: str) -> int:
    h, m = text.split(":")[:2]
    return int(h) * 60 + int(m)


def hourly_grid(rules: list[dict]) -> list[tuple]:
    """Une ligne par (zone, jour, heure) où une règle couvre au moins 30 min de l'heure.

    Si plusieurs panneaux se chevauchent, la durée la plus courte s'applique : c'est elle qui est verbalisable.
    """
    best: dict[tuple, tuple] = {}
    for r in rules:
        start, finish = _minutes(r["start"]), _minutes(r["finish"])
        if finish <= start:
            finish = 24 * 60
        for day in parse_days(r["days"]):
            for hour in range(24):
                if min(finish, (hour + 1) * 60) - max(start, hour * 60) < 30:
                    continue
                key = (int(r["zone_id"]), day, hour)
                rule = (int(r["max_stay_minutes"]), r["code"], r["restriction_type"], float(r["tariff_aud_h"]))
                if key not in best or rule < best[key]:
                    best[key] = rule
    return [(*key, code, kind, stay, tariff) for key, (stay, code, kind, tariff) in sorted(best.items())]
