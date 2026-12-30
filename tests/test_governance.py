"""Réentraînement quotidien et droit à l'effacement."""
import json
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


def test_export_conserve_les_frequences(spark, tmp_path):
    from parksense.jobs.export_examples import SPLITS, export
    row = "active_bays BIGINT, occupied_bays BIGINT, hour INT, dow INT, label DOUBLE, frequency BIGINT"
    paths = [str(tmp_path / "run" / name) for name in SPLITS]
    for i, path in enumerate(paths):
        spark.createDataFrame([(name, 10, 9, 8, 1, 1.0, 5 + i) for name in (SPLITS[i],)], f"split STRING, {row}").write.parquet(path)
    export(spark, paths, tmp_path / "examples.parquet")
    assert {r.split: r.frequency for r in spark.read.parquet(str(tmp_path / "examples.parquet")).collect()} == dict(zip(SPLITS, (5, 6, 7)))


def test_exemples_reels_versionnes(spark):
    """Effectifs publiés dans docs/ARCHIVES.md : le modèle quotidien apprend bien sur les archives de 2019."""
    from parksense.config import TRAINING_EXAMPLES
    rows = spark.read.parquet(TRAINING_EXAMPLES)
    assert {r.split: r.n for r in rows.groupBy("split").agg({"frequency": "sum"}).withColumnRenamed("sum(frequency)", "n").collect()} == {
        "train": 17_276_363, "validation": 2_038_173, "test": 2_025_237}
    assert {r.label for r in dm.examples(spark, "test").select("label").distinct().collect()} == {0.0, 1.0}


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
