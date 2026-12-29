"""Purge et conservation : ce qui part, ce qui reste, et les deux pièges de Delta (flux et rechargement)."""
from datetime import date

import pytest
from pyspark.sql import functions as F

from parksense import retention as r
from parksense import spark as sp
from parksense.jobs import purge

TODAY = date(2026, 12, 28)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    from parksense import config
    monkeypatch.setattr(config, "LAKE", str(tmp_path))
    return tmp_path


def test_limites():
    limits = {f"{p.layer}/{p.name}": p.cutoff(TODAY) for p in r.POLICIES}
    assert limits["bronze/fines_cdc"] == date(2026, 11, 28)
    assert limits["silver/fines"] == date(2025, 12, 28)
    assert r.gold_floor(TODAY) == date(2026, 1, 1)           # décembre 2025 est amputé en Silver : Gold fait foi


def test_purge_seulement_les_lignes_expirees(spark, lake):
    path = f"{lake}/bronze/fines_cdc"
    sp.append(spark.sql("SELECT 1 AS id, DATE'2026-11-27' AS ingest_date UNION ALL SELECT 2, DATE'2026-11-28'"), path, "ingest_date")
    policy = next(p for p in r.POLICIES if p.name == "fines_cdc")
    assert purge.purge(spark, policy, TODAY, dry_run=True) == 1 and sp.read(spark, path).count() == 2
    assert purge.purge(spark, policy, TODAY, dry_run=False) == 1
    assert [x.id for x in sp.read(spark, path).collect()] == [2]


def test_un_jour_purge_nest_jamais_recharge(spark, lake):
    path = f"{lake}/bronze/sensors_history"
    sp.append(spark.sql("SELECT DATE'2026-10-05' AS landing_date, TIMESTAMP'2026-11-01 00:00:00' AS _ingested_at"), path)
    policy = next(p for p in r.POLICIES if p.name == "sensors_history")
    purge.purge(spark, policy, TODAY, dry_run=False)
    assert r.purged_history_days() == {"2026-10-05"}


def test_le_flux_silver_survit_a_une_purge(spark, lake):
    from parksense.jobs.bronze_to_silver import drain
    path, seen = f"{lake}/bronze/essai", []
    handler = lambda df, _: seen.extend(x.id for x in df.collect())
    sp.append(spark.range(0, 4).coalesce(1), path)
    drain(spark, "essai", "essai", handler)
    sp.DeltaTable.forPath(spark, path).delete("id = 1")       # réécrit un fichier déjà lu
    sp.append(spark.range(10, 12).coalesce(1), path)
    drain(spark, "essai", "essai", handler)
    assert sorted(seen) == [0, 1, 2, 3, 10, 11]


def test_gold_garde_les_mois_purges_de_silver(spark, lake):
    rows = lambda *v: spark.createDataFrame([(date.fromisoformat(d), n) for d, n in v], "month_start DATE, n INT")
    r.write_gold(spark, rows(("2025-11-01", 1), ("2025-12-01", 1), ("2026-01-01", 1)), "essai", "month_start", TODAY)
    r.write_gold(spark, rows(("2025-12-01", 99), ("2026-01-01", 2), ("2026-02-01", 2)), "essai", "month_start", TODAY)
    got = {str(x.month_start): x.n for x in sp.read(spark, f"{lake}/gold/essai").collect()}
    assert got == {"2025-11-01": 1, "2025-12-01": 1, "2026-01-01": 2, "2026-02-01": 2}
