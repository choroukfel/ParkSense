"""Deux publications Silver pendant la préparation d'une campagne."""
import json
from pathlib import Path

import pytest

from parksense.jobs import prepare_training as training


def test_snapshot(spark, monkeypatch, tmp_path):
    # Isoler ce scénario des tables des autres tests Spark.
    monkeypatch.setattr(training, "table", lambda layer, name: str(tmp_path / layer / name))
    source = training.table("silver", training.SILVER)
    spark.range(1).write.format("delta").save(source)
    frozen = training.snapshot(spark, "demo")
    spark.range(2).write.format("delta").mode("overwrite").save(source)
    assert frozen.count() == 1
    with pytest.raises(FileExistsError):
        training.snapshot(spark, "demo")
    manifest = Path(training.training_path("demo", "source.json"))
    assert json.loads(manifest.read_text()) == dict(source=source, version=0)
