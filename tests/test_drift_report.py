"""Contrôler le rapport embarqué sans avoir besoin de charger le modèle Spark."""
import json
from math import isclose
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1] / "docs"


def test_frozen_model_report():
    original = json.loads((DOCS / "resultats_riyadh_01.json").read_text())
    report = json.loads((DOCS / "drift_2020.json").read_text())
    assert report["run"] == original["run"]
    assert [m["month"] for m in report["months"]] == [1, 2, 3, 4, 5]
    total = 0
    for month in report["months"]:
        # Les deux méthodes doivent avoir exactement les mêmes observations à prédire.
        actual = month["gbt"]
        assert actual["threshold"] == original["threshold"] == report["threshold"]
        for row in (actual, month["persistence"]):
            assert row["tp"] + row["fn"] == actual["tp"] + actual["fn"]
            assert row["tn"] + row["fp"] == actual["tn"] + actual["fp"]
            assert isclose(row["f1"], 2 * row["tp"] / (2 * row["tp"] + row["fp"] + row["fn"]))
        total += sum(actual[k] for k in ("tp", "fp", "tn", "fn"))
    assert total == 8_172_576
    # Lundi à 10 h, la démo passe de « pas d'alerte » à « alerte » entre 8 et 10 places.
    assert len(report["demo"]) == 7 * 24 * 11
    assert report["demo"][10 * 11 + 8] < report["threshold"] <= report["demo"][10 * 11 + 10]
