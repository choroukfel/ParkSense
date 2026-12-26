from parksense.jobs.gold_occupation import occupation_cube


def test_occupation_cube(spark):
    # Les lignes couvrent deux rues, plusieurs sources et deux mois. Chaque source reste ind?pendante.
    sensors = spark.createDataFrame([
        ("history", "A", True, True, "2026-02-01 00:15"),
        ("history", "A", True, False, "2026-02-01 00:15"),
        ("history", "B", True, True, "2026-02-01 00:15"),
        ("history", "B", False, False, "2026-02-01 00:15"),
        ("replay", "A", True, False, "2026-02-01 00:15"),
        ("melbourne_api", "A", False, True, "2026-02-01 00:15"),
        ("history", "A", True, False, "2026-02-01 01:15"),
        ("history", "A", True, True, "2026-02-02 01:15"),
        ("history", None, True, False, "2026-03-01 01:15"),
    ], "source string, street string, is_active_sensor boolean, is_occupied boolean, t string").selectExpr(
        "*", "7 AS zone_id", "timestamp(t) AS observed_local", "hour(timestamp(t)) AS hour"
    )
    rows = occupation_cube(sensors).collect()
    assert not any(r.source == "melbourne_api" for r in rows)
    hourly = [r for r in rows if r.period == "hour" and r.hour == 0]
    rates = {(r.source, r.street, r.is_zone_total): r.occupancy_rate for r in hourly}
    assert rates["history", "A", 0] == 0.5
    assert rates["history", "B", 0] == 1
    assert rates["history", None, 1] == 2 / 3
    assert rates["replay", None, 1] == 0
    totals = [r for r in rows if r.source == "history" and r.is_zone_total]
    days = {str(r.local_date): r.occupancy_rate for r in totals if r.period == "day"}
    assert days == {"2026-02-01": 0.5, "2026-02-02": 1, "2026-03-01": 0}
    months = {str(r.month_start): r.occupancy_rate for r in totals if r.period == "month"}
    assert months == {"2026-02-01": 0.6, "2026-03-01": 0}
    assert len([r for r in rows if r.month_start.month == 3]) == 6
    # ? chaque niveau, les six observations actives de l'historique doivent ?tre compt?es une seule fois.
    for period in ("hour", "day", "month"):
        assert sum(r.readings for r in totals if r.period == period) == 6
