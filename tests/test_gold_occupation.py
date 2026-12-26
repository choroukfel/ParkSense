from parksense.jobs.gold_occupation import occupation_cube


def test_occupation_cube(spark):
    sensors = spark.createDataFrame([
        ("history", "A", True, True),
        ("history", "A", True, False),
        ("history", "B", True, True),
        ("history", "B", False, False),
        ("replay", "A", True, False),
        ("melbourne_api", "A", False, True),
    ], "source string, street string, is_active_sensor boolean, is_occupied boolean").selectExpr(
        "*", "7 AS zone_id", "timestamp '2026-02-01 00:15:00' AS observed_local", "0 AS hour"
    )
    rows = occupation_cube(sensors).collect()
    assert len(rows) == 5
    rates = {(r.source, r.street, r.is_zone_total): r.occupancy_rate for r in rows}
    assert rates["history", "A", 0] == 0.5
    assert rates["history", "B", 0] == 1
    assert rates["history", None, 1] == 2 / 3
    assert rates["replay", None, 1] == 0
