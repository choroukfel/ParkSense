"""Tests sans Spark : restrictions, référentiels et relevés de l'API."""
import json
from datetime import datetime, timezone

import pytest

from parksense.jobs.live_sensors import messages
from parksense.jobs.prepare_reference import clean, in_ring, parse_restriction
from parksense.restrictions import hourly_grid, parse_days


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


def test_message_de_lapi():
    row = {"kerbsideid": 7, "zone_number": 1, "status_description": "Present", "status_timestamp": "2026-12-22T10:27:12+00:00",
           "lastupdated": "2026-12-22T10:30:00+00:00", "location": {"lon": 144.9, "lat": -37.8}}
    at = datetime(2026, 12, 22, 10, 33, 41, tzinfo=timezone.utc)
    (key, value), = messages([row, {"kerbsideid": None}], at)       # une place sans identifiant est ignorée
    assert key == "7"
    assert json.loads(value) == row | {"kerbsideid": "7", "observed_at": "2026-12-22T10:33:00+00:00", "source": "melbourne_api"}
