from datetime import datetime, timedelta

import pytest

from parksense.jobs.compare_models import chronological_split, metrics


def test_split_excludes_future_labels(spark):
    # La coupure est à la minute 80. La cible de la minute 50 tombe pile sur cette limite.
    start = datetime(2026, 1, 1)
    examples = spark.createDataFrame([(start + timedelta(minutes=i),) for i in (0, 49, 50, 79, 80, 100)],
                                     "observed_at timestamp")
    train, test = chronological_split(examples)
    assert [r.observed_at.minute for r in train.orderBy("observed_at").collect()] == [0, 49]
    assert test.count() == 2


def test_positive_class_metrics(spark):
    # Une vraie alerte, une fausse alerte, un cas manqué et un vrai négatif donnent un F1 de 0,5.
    predictions = spark.createDataFrame([(1., 1., .9), (0., 1., .8), (1., 0., .4), (0., 0., .1)],
                                        "label double, prediction double, score double")
    assert metrics(predictions) == pytest.approx(dict(auc=.75, precision=.5, recall=.5, f1=.5))
