import pytest

from parksense.jobs.compare_models import metrics


def test_positive_class_metrics(spark):
    # Une vraie alerte, une fausse alerte, un cas manqué et un vrai négatif donnent un F1 de 0,5.
    predictions = spark.createDataFrame([(1., 1., .9), (0., 1., .8), (1., 0., .4), (0., 0., .1)],
                                        "label double, prediction double, score double")
    assert metrics(predictions) == pytest.approx(dict(auc=.75, precision=.5, recall=.5, f1=.5))
