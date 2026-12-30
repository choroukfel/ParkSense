"""Réentraînement quotidien sur les données réelles de 2019."""
import pytest

from parksense.jobs import daily_model as dm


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
