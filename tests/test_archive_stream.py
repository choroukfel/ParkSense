"""Un fichier JSON par micro-lot pour imposer un désordre reproductible sans Kafka."""
import json
from datetime import date

from parksense import spark as sp
from parksense.jobs.archive_stream import SCHEMA, start_replay


def test_watermark_and_restart(spark, tmp_path):
    def batch(number, *events):
        # Le test écrit chaque fichier avant de démarrer la requête. Par défaut 0 h UTC
        # correspond à 11 h à Melbourne ce jour-là.
        data = [{"observed_at": f"{day}T00:{minute:02d}:00Z", "zone_id": "archive:" + zone,
                 "active_bays": 10, "occupied_bays": 8} for day, minute, zone in events]
        (tmp_path / f"{number}.json").write_text("\n".join(map(json.dumps, data)))
        stream = spark.readStream.schema(SCHEMA).json(str(tmp_path))
        query = start_replay(stream, date(2019, 12, 2))
        query.awaitTermination(120)
        assert not query.isActive
        return query

    day = "2019-12-02"
    first = batch(1, (day, 20, "A"), (day, 20, "A"), ("2026-12-02", 55, "hors-jour"))
    # Après reprise, A est un doublon, B a cinq minutes de retard, C en a vingt.
    second = batch(2, (day, 20, "A"), (day, 15, "B"), (day, 0, "C"), (day, 40, "D"))
    assert first.id == second.id
    operators = [op for p in second.recentProgress for op in p["stateOperators"]]
    assert sum(op["numRowsDroppedByWatermark"] for op in operators) == 1
    # Le watermark est désormais à 00:30. Le nouvel instant de A est une observation distincte.
    third = batch(3, (day, 20, "A"), (day, 45, "A"))
    assert third.id == first.id
    rows = sp.read(spark, sp_path()).collect()
    assert sorted((r.zone_id, r.observed_at.minute) for r in rows) == [
        ("archive:A", 20), ("archive:A", 45), ("archive:B", 15), ("archive:D", 40)]
    assert all(r.occupancy_rate == 0.8 and r.hour == 11 for r in rows)


def sp_path():
    # Résoudre le chemin dans le lake temporaire de pytest.
    from parksense.config import table
    return table("silver", "archive_features_v1_2019-12-02_10m")
