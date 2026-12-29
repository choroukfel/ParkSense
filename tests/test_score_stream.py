"""Contrôler le contrat Kafka sans lancer de broker."""
import json
from datetime import date
from unittest.mock import Mock

import pytest
from confluent_kafka import TopicPartition

from parksense.jobs.score_stream import decode, pinned_version, remaining_messages


def test_decode(spark):
    # À Melbourne, 13 h UTC la veille correspond à minuit en décembre.
    zone = "archive:42"
    data = dict(zone_id=zone, observed_at="2019-12-01T13:00:00Z",
                active_bays=6, occupied_bays=5, complete=True)
    values = [json.dumps({**data, **change}) for change in (
        {}, dict(complete=False), dict(zone_id="archive:43"), dict(occupied_bays=-1),
        dict(occupied_bays=7), dict(observed_at="2019-12-01T12:55:00Z"),
        dict(observed_at="2019-12-01T13:01:00Z"))] + ["{"]
    raw = spark.createDataFrame([("test", 0, i, 0, zone, v) for i, v in enumerate(values)],
                                ["topic", "partition", "offset", "timestamp", "key", "value"])
    assert [r.offset for r in decode(raw, date(2019, 12, 2)).collect()] == [0]


def test_restart(tmp_path):
    # Le registre peut changer pendant la panne. La session garde sa version initiale.
    client = Mock()
    entry = client.get_model_version_by_alias.return_value
    entry.version = "1"
    assert pinned_version(client, tmp_path, 10) == "1"
    entry.version = "2"
    assert pinned_version(client, tmp_path, 10) == "1"
    with pytest.raises(ValueError):
        pinned_version(client, tmp_path, 15)


def test_backlog():
    admin, future = Mock(), Mock()
    future.result.return_value.offset = 92016
    admin.list_offsets.return_value = {TopicPartition("demo", 0): future}
    progress = {"sources": [{"endOffset": {"demo": {"0": 20000}}}]}
    assert remaining_messages(admin, "demo", progress) == 72016
