"""Le catalogue est complet et cohérent, sans OpenMetadata."""
from pathlib import Path

import pytest

from parksense.jobs import catalogue as c
from parksense.jobs.purge import GOLD_TABLES
from parksense.retention import POLICIES


@pytest.fixture
def cat(monkeypatch):
    monkeypatch.setattr(c, "CATALOGUE", Path(__file__).parents[1] / "governance" / "catalogue.yml")
    return c.load()


def test_proprietaires_et_lignage_existent(cat):
    names = {f"{layer}.{t}" for layer, tables in cat["tables"].items() for t in tables}
    for full in names:
        spec = c.entry(cat, full)
        assert spec["owner"] in cat["owners"] and spec["description"]
        assert set(spec.get("upstream", [])) <= names, full


def test_catalogue_et_purge_disent_la_meme_chose(cat):
    purged = {f"{p.layer}.{p.name}" for p in POLICIES}
    announced = {f"{layer}.{t}" for layer in ("bronze", "silver") for t, s in cat["tables"][layer].items()
                 if s.get("retention", cat["layers"][layer]["retention"])}
    assert purged == announced
    assert set(GOLD_TABLES) <= set(cat["tables"]["gold"])


def test_etiquettes_pii(cat):
    raw = c.column(cat, c.entry(cat, "bronze.fines_cdc"), {"name": "value", "type": "string"})
    other = c.column(cat, c.entry(cat, "bronze.sensors_stream"), {"name": "value", "type": "string"})
    assert raw["tags"][0]["tagFQN"] == "PII.Sensitive" and other["tags"] == []
    assert c.column(cat, {}, {"name": "plate_hash", "type": "string"})["tags"][0]["tagFQN"] == "PII.NonSensitive"
    assert c.column(cat, {}, {"name": "amount_aud", "type": "decimal(8,2)"})["precision"] == 8


def test_table_oubliee_detectee(cat):
    assert c.undocumented(cat, {"gold.occupation", "gold.nouvelle"}) == ["gold.nouvelle"]
