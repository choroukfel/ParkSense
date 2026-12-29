"""Réentraînement quotidien et droit à l'effacement."""
import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from parksense import spark as sp
from parksense.jobs import daily_model as dm
from parksense.jobs import erase_plate as er


def f1(value):
    return {"f1": value}


def test_promotion_seulement_si_meilleur():
    assert dm.should_promote({"candidate": f1(0.2)})
    assert dm.should_promote({"candidate": f1(0.61), "production": f1(0.60)})
    assert not dm.should_promote({"candidate": f1(0.60), "production": f1(0.60)})


def test_decoupage_dans_le_temps_sans_fuite(spark):
    from parksense.features import training_examples
    start = datetime(2026, 12, 1)
    zones = spark.createDataFrame([("history", 1, start + timedelta(minutes=30 * i), 0.5) for i in range(201)],
                                  "source STRING, zone_id INT, observed_at TIMESTAMP, occupancy_rate DOUBLE")
    split = dm.temporal_split(zones)
    ends = {r.split: (r.lo, r.hi) for r in split.groupBy("split").agg({"observed_at": "min"}).withColumnRenamed("min(observed_at)", "lo")
            .join(split.groupBy("split").agg({"observed_at": "max"}).withColumnRenamed("max(observed_at)", "hi"), "split").collect()}
    assert ends["train"][1] < ends["validation"][0] and ends["validation"][1] < ends["test"][0]
    assert training_examples(split).count() == 201 - 3          # la dernière mesure de chaque période n'a pas de réponse


def test_nom_de_campagne_refuse():
    with pytest.raises(ValueError):
        dm.folder("../silver")


def test_effacement_bronze_sans_trace_dans_le_journal(spark, tmp_path, monkeypatch):
    from parksense import config
    monkeypatch.setattr(config, "LAKE", str(tmp_path))
    event = lambda i, plate: json.dumps({"before": None, "after": {"fine_id": i, "license_plate": plate}, "op": "c"})
    path = f"{tmp_path}/bronze/fines_cdc"
    df = spark.createDataFrame([(event(1, "1AB-2CD"), "t", 0, 1), (event(2, "9ZZ-9ZZ"), "t", 0, 2), (None, "t", 0, 3)],
                               "value STRING, topic STRING, partition INT, offset LONG")
    sp.append(df.coalesce(1), path)
    from pyspark.sql import functions as F
    from parksense import silver as s
    h = spark.range(1).select(s.pseudonymize(F.lit(er.normalize("1ab 2cd")), config.pii_salt())).first()[0]
    assert er.delete_matching(spark, path, er.bronze_matches(spark, h), ["topic", "partition", "offset"]) == 1
    assert er.bronze_matches(spark, h).count() == 0
    assert sorted(r.offset for r in sp.read(spark, path).collect()) == [2, 3]
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    sp.DeltaTable.forPath(spark, path).vacuum(0)
    assert spark.read.parquet(path).filter("value LIKE '%1AB-2CD%'").count() == 0
    log = "".join(p.read_text() for p in Path(path, "_delta_log").glob("*.json"))
    assert "1AB-2CD" not in log and "1AB2CD" not in log
