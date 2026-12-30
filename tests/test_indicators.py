"""Indicateurs du tableau de bord, sur quelques relevés dont le résultat se calcule à la main."""
from datetime import datetime, timedelta

from parksense import indicators as ind

T0 = datetime(2026, 12, 21, 0, 0)            # 11 h à Melbourne
DDL = ("kerbside_id INT, zone_id INT, street STRING, observed_at TIMESTAMP, observed_local TIMESTAMP, dow INT, hour INT, "
       "is_occupied BOOLEAN, status_since TIMESTAMP, is_active_sensor BOOLEAN, restriction_type STRING, "
       "max_stay_minutes INT, source STRING")


def reading(minute, bay=1, occupied=True, since=0, stay=60, source="melbourne_api", active=True, zone=7):
    at = T0 + timedelta(minutes=minute)
    local = at + timedelta(hours=11)
    return (bay, zone, "Lygon Street", at, local, 1, local.hour, occupied, T0 + timedelta(minutes=since), active, "payant", stay, source)


def df(spark, rows):
    return spark.createDataFrame(rows, DDL)


def test_seuls_les_capteurs_actifs_de_lapi_comptent(spark):
    rows = [reading(0), reading(1, source="test_casse"), reading(2, active=False), reading(3, zone=None)]
    assert [r.observed_at for r in ind.published(df(spark, rows)).collect()] == [T0]


def test_depassement_certain_seulement(spark):
    rows = ([reading(m, bay=1) for m in range(0, 66, 5)]                     # 65 min pour 60 autorisées
            + [reading(m, bay=2) for m in range(0, 61, 5)]                   # 60 min pile : pas un dépassement
            + [reading(m, bay=3, since=-600, stay=480 if m < 30 else 60) for m in range(0, 66, 5)]  # garée avant le panneau
            + [reading(0, bay=4, occupied=False)])
    r, = ind.stays_by_street(df(spark, rows)).collect()
    assert (r.stays, r.limited_stays, r.overstays) == (3, 3, 1)
    assert r.stay_minutes == 65 + 60 + 665


def test_minutes_de_saturation(spark):
    full = [reading(m, bay=b) for m in (0, 1) for b in range(5)]
    half = [reading(2, bay=b, occupied=b < 2) for b in range(5)]
    small = [reading(0, bay=b, zone=8) for b in range(4)]                    # moins de 5 capteurs : exclue
    r, = ind.saturation_by_day(df(spark, full + half + small)).collect()
    assert (r.zone_id, r.saturated_minutes, r.observed_minutes, r.peak_rate) == (7, 2, 3, 1.0)


def test_cube_publie_en_place_minutes(spark):
    from parksense.jobs.gold_occupation import occupation_cube
    rows = [reading(0), reading(1, occupied=False), reading(61), reading(2, source="test_casse")]
    out = {r.hour: (r.place_minutes, r.occupied_minutes) for r in ind.published_cube(occupation_cube(df(spark, rows))).collect()}
    assert out == {11: (2, 1), 12: (1, 1)}
