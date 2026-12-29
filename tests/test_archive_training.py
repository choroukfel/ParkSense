"""Petits calculs vérifiables à la main avant d'interpréter les résultats de 2019."""
import pytest

from parksense.evaluation import evaluate, score_counts
from parksense.jobs.prepare_training import compact_examples, training_path
from parksense.jobs.train_archive import add_weights


def test_auc_and_threshold():
    # Le score 0,4 est partagé par une saturation et une non-saturation.
    # Sur quatre paires possibles, trois sont bien classées et une est à égalité.
    validation = [(0.8, 1, 0), (0.4, 1, 1), (0.1, 0, 1)]
    best = evaluate(validation)
    assert best["auc"] == pytest.approx(3.5 / 4)
    assert best["threshold"] == 0.4
    assert best["f1"] == pytest.approx(0.8)
    # Même si novembre favoriserait un autre seuil, garder celui appris sur octobre.
    test = evaluate([(0.3, 1, 0), (0.1, 0, 1)], best["threshold"])
    assert test["fn"] == 1 and test["f1"] == 0


def test_persistence_threshold():
    # Seule une occupation strictement supérieure à 90 % déclenche la persistance.
    result = evaluate([(0.95, 1, 0), (0.9, 0, 2)], 0.9, strict=True)
    assert result["fp"] == 0 and result["f1"] == 1
    with pytest.raises(ValueError):
        evaluate([(0.2, 1, 0)])


def test_frequencies_and_balancing(spark):
    # Trois cas négatifs identiques et un positif donnent deux groupes distincts.
    raw = spark.createDataFrame([(0.0,), (0.0,), (0.0,), (1.0,)], ["label"]).selectExpr(
        "'train' split", "10 active_bays", "8 occupied_bays", "9 hour", "1 dow", "label")
    grouped = add_weights(compact_examples(raw))
    assert sorted((r.frequency, r.balanced) for r in grouped.collect()) == [(1, 2), (3, 2)]
    # Lors de l'évaluation, la fréquence réelle 1 contre 3 doit être retrouvée.
    hist = score_counts(grouped.selectExpr("*", "0.5D score"))
    assert hist == [(0.5, 1, 3)]
    assert evaluate(hist)["auc"] == 0.5


def test_training_path():
    # Un identifiant de campagne ne doit jamais désigner un autre dossier.
    with pytest.raises(ValueError):
        training_path("../archive", "test")
