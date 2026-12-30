from datetime import datetime, timedelta

from parksense.features import FEATURE_COLUMNS, training_examples, zone_features


def test_zone_features_and_labels(spark):
    start = datetime(2026, 2, 1, 13)
    # À 30 min, 9/10 donne 0. À 60 min, 5/5 donne 1. La mesure à 95 min ne remplace pas celle à 90 min.
    rows = []
    for source, zone, minute, count, occupied in [
        ("melbourne_api", 7, 0, 5, 3), ("melbourne_api", 7, 30, 10, 9), ("melbourne_api", 7, 60, 5, 5),
        ("melbourne_api", 7, 95, 5, 5), ("melbourne_archive", 7, 90, 5, 5),
        ("melbourne_api", 8, 0, 4, 4), ("melbourne_api", None, 0, 5, 5),
    ]:
        # Ajouter volontairement un capteur inactif par groupe pour tester le filtre.
        for bay in range(count + 1):
            rows.append((source, zone, start + timedelta(minutes=minute), minute // 60, 1,
                         bay < count, bay < occupied))
    sensors = spark.createDataFrame(rows, "source string, zone_id int, observed_at timestamp, hour int, "
                                    "dow int, is_active_sensor boolean, is_occupied boolean")
    zones = zone_features(sensors)
    assert zones.count() == 5
    examples = training_examples(zones).orderBy("observed_at").collect()
    assert [r.label for r in examples] == [0.0, 1.0]
    assert examples[0].active_bays == 5
    assert examples[0].occupancy_rate == 0.6
    assert examples[0].hour_cos == 1
    assert all(r[c] is not None for r in examples for c in FEATURE_COLUMNS)
