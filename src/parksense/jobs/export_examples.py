"""Écrit les exemples réels d'une campagne du Membre 2 dans un seul fichier, versionné, pour le réentraînement quotidien.

    docker compose run --rm --no-deps -u root -v ./data:/app/data batch python -m parksense.jobs.export_examples <campagne>

La campagne doit être passée par prepare_training. À refaire seulement si les archives ou les variables changent.
"""
import argparse
import shutil
from pathlib import Path

from pyspark.sql import functions as F

from parksense import spark as sp
from parksense.config import TRAINING_EXAMPLES
from parksense.jobs.prepare_training import training_path

SPLITS = ("train", "validation", "test")
KEYS = ["split", "active_bays", "occupied_bays", "hour", "dow", "label"]


def export(spark, paths: list[str], target: Path) -> None:
    rows = spark.read.option("basePath", str(Path(paths[0]).parent)).parquet(*paths)
    rows = rows.select("split", *(F.col(c).cast("int") for c in KEYS[1:5]), F.col("label").cast("double"),
                       F.col("frequency").cast("long"))
    temp = target.with_suffix(".tmp")
    rows.coalesce(1).sortWithinPartitions(*KEYS).write.mode("overwrite").parquet(str(temp))
    part, = temp.glob("part-*.parquet")
    part.replace(target)
    shutil.rmtree(temp)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("run")
    run, target = ap.parse_args().run, Path(TRAINING_EXAMPLES)
    target.parent.mkdir(parents=True, exist_ok=True)
    session = sp.get_spark("export-examples")
    export(session, [training_path(run, s) for s in SPLITS], target)
    session.read.parquet(str(target)).groupBy("split", "label").agg(F.count("*").alias("groupes"), F.sum("frequency").alias("exemples")).orderBy("split", "label").show()
    print(f"{target} : {target.stat().st_size / 1e6:.1f} Mo")
    session.stop()
