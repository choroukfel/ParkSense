from datetime import date

from parksense.jobs.archive_day import period, snapshots


def test_period():
    assert [period(date(2019, m, 1)) for m in range(9, 13)] == ["train", "validation", "test", "replay"]


def test_archive_ticks(spark):
    events = spark.createDataFrame([
        ("2019-11-30 23:59", "2019-12-01 00:05", True),
        ("2019-12-01 00:05", "2019-12-01 00:10", False),
        ("2019-12-01 00:05", "2019-12-01 00:10", False),
        ("2019-12-01 00:11", "2019-12-01 00:14", False),
        ("2019-12-01 00:14", "2019-12-01 00:21", True),
        ("2019-12-01 00:15", "2019-12-01 00:19", False),
        ("2019-12-01 00:25", "2019-12-01 00:30", True),
        ("2019-12-01 00:25", "2019-12-01 00:35", True),
    ], "a string, b string, occupied boolean").selectExpr(
        "timestamp(a) as start_local", "timestamp(b) as end_local", "occupied",
        "'5' as bay_id", "'A' as street", "'3' as street_id", "'2' as cross_a", "'1' as cross_b")
    rows = snapshots(events, date(2019, 12, 1)).orderBy("observed_at").collect()
    assert [(r.observed_local.minute, r.is_occupied) for r in rows] == [
        (0, True), (5, False), (20, True), (30, True)]
    assert rows[0].zone_id == "archive:3:1:2"
    assert rows[0].observed_at.isoformat() == "2019-11-30T13:00:00"
    assert rows[0].dow == 7
