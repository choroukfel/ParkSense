from parksense.jobs.gold_occupation import occupation_cube


def test_occupation_cube(spark):
    # Les lignes couvrent deux rues, plusieurs sources et deux mois. Chaque source reste indépendante.
    sensors = spark.createDataFrame([
        ("melbourne_api", "A", True, True, "2026-02-01 00:15"),
        ("melbourne_api", "A", True, False, "2026-02-01 00:15"),
        ("melbourne_api", "B", True, True, "2026-02-01 00:15"),
        ("melbourne_api", "B", False, False, "2026-02-01 00:15"),
        ("melbourne_archive", "A", True, False, "2026-02-01 00:15"),
        ("autre_source", "A", False, True, "2026-02-01 00:15"),
        ("melbourne_api", "A", True, False, "2026-02-01 01:15"),
        ("melbourne_api", "A", True, True, "2026-02-02 01:15"),
        ("melbourne_api", None, True, False, "2026-03-01 01:15"),
    ], "source string, street string, is_active_sensor boolean, is_occupied boolean, t string").selectExpr(
        "*", "7 AS zone_id", "timestamp(t) AS observed_local", "hour(timestamp(t)) AS hour"
    )
    rows = occupation_cube(sensors).collect()
    assert not any(r.source == "autre_source" for r in rows)
    hourly = [r for r in rows if r.period == "hour" and r.hour == 0]
    rates = {(r.source, r.street, r.is_zone_total): r.occupancy_rate for r in hourly}
    assert rates["melbourne_api", "A", 0] == 0.5
    assert rates["melbourne_api", "B", 0] == 1
    assert rates["melbourne_api", None, 1] == 2 / 3
    assert rates["melbourne_archive", None, 1] == 0
    totals = [r for r in rows if r.source == "melbourne_api" and r.is_zone_total]
    days = {str(r.local_date): r.occupancy_rate for r in totals if r.period == "day"}
    assert days == {"2026-02-01": 0.5, "2026-02-02": 1, "2026-03-01": 0}
    months = {str(r.month_start): r.occupancy_rate for r in totals if r.period == "month"}
    assert months == {"2026-02-01": 0.6, "2026-03-01": 0}
    assert len([r for r in rows if r.month_start.month == 3]) == 6
    # À chaque niveau, les six observations actives de l'API doivent être comptées une seule fois.
    for period in ("hour", "day", "month"):
        assert sum(r.readings for r in totals if r.period == period) == 6
