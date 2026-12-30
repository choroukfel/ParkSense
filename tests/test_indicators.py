"""Indicateurs du tableau de bord, sur quelques relevés dont le résultat se calcule à la main."""
from datetime import datetime, timedelta

from parksense import indicators as ind

T0 = datetime(2026, 12, 21, 0, 0)            # 11 h à Melbourne
DDL = ("kerbside_id INT, zone_id INT, street STRING, observed_at TIMESTAMP, observed_local TIMESTAMP, dow INT, hour INT, "
       "is_occupied BOOLEAN, status_since TIMESTAMP, is_active_sensor BOOLEAN, restriction_type STRING, "
       "max_stay_minutes INT, source STRING")


def reading(minute, bay=1, occupied=True, since=0, stay=60, source="history", active=True, zone=7):
    at = T0 + timedelta(minutes=minute)
    local = at + timedelta(hours=11)
    return (bay, zone, "Lygon Street", at, local, 1, local.hour, occupied, T0 + timedelta(minutes=since), active, "payant", stay, source)


def df(spark, rows):
    return spark.createDataFrame(rows, DDL)


def test_historique_puis_une_seule_source_en_direct(spark):
    rows = [reading(0), reading(5), reading(3, source="replay"), reading(6, source="replay"),
            reading(7, source="melbourne_api", active=False), reading(8, zone=None, source="replay")]
    kept = [(r.source, r.observed_at) for r in ind.reconcile(df(spark, rows)).orderBy("observed_at").collect()]
    assert kept == [("history", T0), ("history", T0 + timedelta(minutes=5)), ("replay", T0 + timedelta(minutes=6))]
    with_api = ind.reconcile(df(spark, rows + [reading(9, source="melbourne_api")])).collect()
    assert {r.source for r in with_api} == {"history", "melbourne_api"}


def test_depassement_certain_seulement(spark):
    rows = ([reading(m, bay=1) for m in range(0, 66, 5)]                     # 65 min pour 60 autorisées
            + [reading(m, bay=2) for m in range(0, 61, 5)]                   # 60 min pile : pas un dépassement
            + [reading(m, bay=3, since=-600, stay=480 if m < 30 else 60) for m in range(0, 66, 5)]  # garée avant le panneau
            + [reading(0, bay=4, occupied=False)])
    r, = ind.stays_by_street(df(spark, rows)).collect()
    assert (r.stays, r.limited_stays, r.overstays) == (3, 3, 1)
    assert r.stay_minutes == 65 + 60 + 665


def test_minutes_de_saturation_et_cadence(spark):
    full = [reading(m, bay=b) for m in (0, 5) for b in range(5)]
    half = [reading(10, bay=b, occupied=b < 2) for b in range(5)]
    live = [reading(11, bay=b, source="replay") for b in range(5)]
    small = [reading(0, bay=b, zone=8) for b in range(4)]                    # moins de 5 capteurs : exclue
    r, = ind.saturation_by_day(df(spark, full + half + live + small), 5).collect()
    assert (r.zone_id, r.saturated_minutes, r.observed_minutes, r.peak_rate) == (7, 11, 16, 1.0)


def test_cube_reconcilie_en_place_minutes(spark):
    from parksense.jobs.gold_occupation import occupation_cube
    rows = [reading(0), reading(5, occupied=False), reading(5, source="replay"), reading(61, source="replay")]
    out = {(r.hour, r.source): (r.place_minutes, r.occupied_minutes)
           for r in ind.reconcile_cube(occupation_cube(df(spark, rows)), "replay", 5).collect()}
    assert out == {(11, "history"): (10, 5), (12, "replay"): (1, 1)}


def test_petites_cellules_damendes_masquees(spark):
    rows = [(1, T0, "99.00")] * 5 + [(2, T0, "99.00")] * 4
    fines = spark.createDataFrame(rows, "zone_id INT, issued_at TIMESTAMP, amount_aud STRING").selectExpr(
        "zone_id", "issued_at", "CAST(amount_aud AS DECIMAL(8,2)) AS amount_aud")
    r, = ind.fines_by_zone_hour(fines).collect()
    assert (r.zone_id, r.hour, r.fines, float(r.amount_aud)) == (1, 11, 5, 495.0)
