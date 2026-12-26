import pytest

from parksense.features import archive_examples, features_from_counts, zone_features
from parksense.jobs.archive_batch import prepare_counts
from parksense.jobs.gold_occupation import cube_from_counts


def test_archive_boundaries(spark):
    # Ces dates couvrent trois fronti?res et les deux changements d'heure de Melbourne.
    times = ["2019-09-30 23:15", "2019-09-30 23:45", "2019-10-01 00:15", "2019-10-01 00:45",
             "2019-10-31 23:45", "2019-11-01 00:15", "2019-11-01 00:45", "2019-11-30 23:45",
             "2019-12-01 00:15", "2019-12-01 00:45", "2020-01-01 00:15",
             "2019-04-07 02:30", "2019-10-06 02:30"]
    raw = spark.createDataFrame([(t,) for t in times], "t string").selectExpr(
        "cast(t as timestamp_ntz) observed_local", "'archive:3:1:2' zone_id", "'A' street",
        "5L active_bays", "5L occupied_bays")
    counts = prepare_counts(raw)
    assert counts.count() == 10
    # Trois couples valides subsistent. D?cembre et les couples qui changent de p?riode sont exclus.
    rows = archive_examples(counts).orderBy("observed_at").collect()
    assert [(r.split, r.label) for r in rows] == [("train", 1), ("validation", 1), ("test", 1)]
    with pytest.raises(ValueError):
        archive_examples(counts, ("replay",))


def test_compressed_counts_match_replay(spark):
    counts = prepare_counts(spark.sql("""
        SELECT 'archive:3:1:2' zone_id, 'A' street, timestamp '2019-12-02 09:00' observed_local,
               6L active_bays, 4L occupied_bays
    """))
    # Reconstituer sept capteurs dont un inactif et quatre occup?s. Le taux attendu est 4/6.
    sensors = counts.crossJoin(spark.range(7)).selectExpr(
        "source", "zone_id", "observed_at", "hour", "dow", "id < 6 is_active_sensor", "id < 4 is_occupied")
    columns = zone_features(sensors).columns
    assert features_from_counts(counts).select(*columns).collect() == zone_features(sensors).collect()
    assert {r.occupancy_rate for r in cube_from_counts(counts).collect()} == {4 / 6}
