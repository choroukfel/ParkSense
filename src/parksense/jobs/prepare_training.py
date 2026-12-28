"""Préparer les exemples réels à +30 minutes pour une campagne d'entraînement."""
import argparse
import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from parksense.config import table
from parksense.features import archive_examples
from parksense.jobs.archive_batch import SILVER


def compact_examples(rows):
    """Conserver la fréquence des exemples qui présentent les mêmes entrées et la même réponse."""
    # Exemple : deux zones ont 8 places occupées sur 10 le lundi à 9 h, avec la même cible.
    # Le modèle ne reçoit ni le nom de la zone ni la date. Il voit donc deux vecteurs identiques.
    # Une ligne de fréquence 2 garde leur poids et réduit le travail à chaque itération.
    # La cible fait partie de la clé : les réponses opposées ne sont jamais fusionnées.
    return (rows.groupBy("split", "active_bays", "occupied_bays", "hour", "dow", "label")
            .agg(F.count("*").alias("frequency")))


def training_path(run, split):
    # Chaque campagne possède son propre dossier pour pouvoir reproduire la sélection.
    if not run.replace("-", "").replace("_", "").isalnum():
        raise ValueError("Nom de campagne invalide")
    return table("silver", f"ml_2019/{run}/{split}")


def snapshot(spark, run):
    """Figer Silver avant la première lecture, même si un autre job publie entre deux périodes."""
    source = table("silver", SILVER)
    version = DeltaTable.forPath(spark, source).history(1).select("version").first().version
    manifest = Path(training_path(run, "source.json"))
    # Une ancienne campagne sans manifeste ne doit jamais recevoir la version du jour.
    manifest.parent.mkdir(parents=True, exist_ok=False)
    manifest.write_text(json.dumps(dict(source=source, version=version)), encoding="utf-8")
    return spark.read.format("delta").option("versionAsOf", version).load(source)


if __name__ == "__main__":
    from parksense import spark as sp

    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    run = parser.parse_args().run
    spark = sp.get_spark("prepare-training", shuffle=96)
    counts = snapshot(spark, run)
    # Chaque jointure temporelle est limitée à une seule période. Décembre reste au rejeu.
    for split in ("train", "validation", "test"):
        print("Préparation", split, flush=True)
        path = training_path(run, split)
        examples = archive_examples(counts, (split,))
        compact_examples(examples).coalesce(8).write.mode("errorifexists").parquet(path)
        # La somme des fréquences doit retrouver le profil calculé sur les exemples non regroupés.
        spark.read.parquet(path).groupBy("label").agg(F.count("*"), F.sum("frequency")).show()
    spark.stop()
