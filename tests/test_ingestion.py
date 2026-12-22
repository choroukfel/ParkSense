"""Tests sans Spark : restrictions, référentiels, générateur et rejeu."""
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

from parksense.jobs import replay
from parksense.jobs.generate_history import ar1, profile
from parksense.jobs.prepare_reference import clean, in_ring, parse_restriction
from parksense.restrictions import hourly_grid, parse_days

UTC = timezone.utc


@pytest.mark.parametrize("code, expected", [
    ("MP2P", ("payant", 120, 7.0)), ("2P", ("gratuit_limite", 120, 0.0)), ("LZ30", ("livraison", 30, 0.0)),
    ("QP", ("gratuit_limite", 15, 0.0)), ("FP15", ("gratuit_limite", 15, 0.0)), ("PP", ("payant", 480, 4.0)),
    ("DP2P", ("pmr", 120, 0.0)), ("???", ("autre", 480, 0.0))])
def test_codes_de_panneaux(code, expected):
    assert parse_restriction(code) == expected


def test_jours():
    assert parse_days("Mon-Fri") == [1, 2, 3, 4, 5]
    assert parse_days("Sat") == [6]
    assert parse_days("Sat-Mon") == [6, 7, 1]


def rule(**kw):
    return {"zone_id": 1, "days": "Mon", "start": "07:30:00", "finish": "10:00:00", "code": "2P",
            "restriction_type": "gratuit_limite", "max_stay_minutes": 120, "tariff_aud_h": 0.0} | kw


def test_grille_demi_heure_et_chevauchement():
    grid = hourly_grid([rule(), rule(start="09:00:00", finish="10:00:00", code="LZ30", restriction_type="livraison", max_stay_minutes=30)])
    assert [(h, code) for _, _, h, code, *_ in grid] == [(7, "2P"), (8, "2P"), (9, "LZ30")]


def test_texte_sans_separateur():
    assert clean('Rue "A", face\nau parc') == "Rue A face au parc"


def test_point_dans_polygone():
    square = [[0, 0], [0, 2], [2, 2], [2, 0], [0, 0]]
    assert in_ring(1, 1, square) and not in_ring(3, 1, square)


def test_bureaux_pleins_a_midi_en_semaine():
    hours, no = np.array([3.0, 12.5]), np.array([False, False])
    night, noon = profile("bureaux", hours, no, no)
    assert noon - night > 2
    assert profile("bureaux", hours, ~no, no)[1] < noon      # week-end plus calme


def test_bruit_autocorrele():
    x = ar1(np.random.default_rng(0), 20_000, 1, 0.95, 0.5)[:, 0]
    assert abs(x.std() - 0.5) < 0.08
    assert np.corrcoef(x[:-1], x[1:])[0, 1] > 0.9


END = datetime(2026, 12, 22, tzinfo=UTC)


@pytest.mark.parametrize("tick, weeks", [
    (END - timedelta(minutes=1), 0), (END, 1), (END + timedelta(days=6, hours=23), 1), (END + timedelta(days=7), 2)])
def test_rejeu_decale_de_semaines_entieres(tick, weeks):
    shift = replay.week_shift(tick, END)
    assert shift == timedelta(weeks=weeks)
    assert tick - shift < END and (tick - shift).weekday() == tick.weekday()


def test_message_rejoue(monkeypatch):
    seen = []

    def fake(source):
        seen.append(source)
        return [{"kerbsideid": 7, "zone_number": 1, "status_description": "Present", "lat": -37.8, "lon": 144.9,
                 "status_timestamp": source - timedelta(minutes=3)}]
    monkeypatch.setattr(replay, "snapshot", fake)
    tick = END + timedelta(hours=10, minutes=33)
    (key, value), = replay.messages(tick, {"step_minutes": 5, "end": END.isoformat()})
    assert key == "7" and '"observed_at":"2026-12-22T10:33:00+00:00"' in value and '"source":"replay"' in value
    assert seen == [datetime(2026, 12, 15, 10, 30, tzinfo=UTC)]                    # dernier relevé connu, une semaine avant
    assert '"status_timestamp":"2026-12-22T10:27:00+00:00"' in value               # décalé du même écart, jamais futur
