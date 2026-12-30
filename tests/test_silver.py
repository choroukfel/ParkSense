"""Règles qualité, conformité des capteurs et application du CDC, sur quelques lignes."""
import hashlib
import json
from datetime import datetime, timedelta, timezone

import pytest

from parksense import quality as q
from parksense import silver as s

NOW = datetime(2026, 12, 21, 3, 0, tzinfo=timezone.utc)      # lundi 14 h à Melbourne
SALT = "sel-de-test-0123456789"
SENSOR_DDL = ("kerbside_id INT, status STRING, status_since TIMESTAMP, observed_at TIMESTAMP, lat DOUBLE, lon DOUBLE, "
              "source STRING, _ingested_at TIMESTAMP")


@pytest.fixture(scope="module")
def bays(spark):
    return spark.createDataFrame([(1, -37.81, 144.96, 100, "Lygon Street"), (2, -37.81, 144.96, None, "Rue inconnue")],
                                 "kerbside_id INT, lat DOUBLE, lon DOUBLE, zone_id INT, street STRING")


def sensor(**kw):
    row = {"kerbside_id": 1, "status": "Present", "status_since": NOW - timedelta(hours=1), "observed_at": NOW,
           "lat": -37.81, "lon": 144.96, "source": "test", "_ingested_at": NOW + timedelta(seconds=30)} | kw
    return tuple(row.values())


@pytest.mark.parametrize("change, reasons", [
    ({}, []),
    ({"status": "Inconnu"}, ["status_invalide"]),
    ({"status": None}, ["status_invalide"]),
    ({"lat": 0.0, "lon": 0.0}, ["latitude_hors_perimetre", "longitude_hors_perimetre"]),
    ({"observed_at": NOW + timedelta(days=2)}, ["horodatage_futur"]),
    ({"observed_at": None}, ["horodatage_absent", "horodatage_futur"]),
    ({"kerbside_id": 999}, ["place_inconnue"]),
    ({"observed_at": NOW + timedelta(minutes=2)}, []),       # léger décalage d'horloge toléré
])
def test_regles_capteurs(spark, bays, change, reasons):
    df = spark.createDataFrame([sensor(**change)], SENSOR_DDL)
    row = q.tag(s.prepare_sensors(df, bays), q.SENSOR_RULES, ["kerbside_id", "observed_at"]).first()
    assert row.reject_reasons == reasons


def test_doublon_une_seule_ligne_gardee(spark, bays):
    df = spark.createDataFrame([sensor(), sensor(), sensor(observed_at=NOW - timedelta(minutes=1))], SENSOR_DDL)
    rows = q.tag(s.prepare_sensors(df, bays), q.SENSOR_RULES, ["kerbside_id", "observed_at"]).collect()
    assert sorted(len(r.reject_reasons) for r in rows) == [0, 0, 1]


def test_great_expectations_refuse_un_lot_casse(spark, bays, tmp_path, monkeypatch):
    monkeypatch.setattr(q, "DOCS_ROOT", str(tmp_path))
    minute = timedelta(minutes=1)
    good = [sensor(observed_at=NOW - minute * i) for i in range(100)]
    tag = lambda rows: q.tag(s.prepare_sensors(spark.createDataFrame(rows, SENSOR_DDL), bays), q.SENSOR_RULES,
                             ["kerbside_id", "observed_at"])
    ok = good + [sensor(status="Inconnu", observed_at=NOW - minute * 200)]
    broken = good[:50] + [sensor(status="Inconnu", observed_at=NOW - minute * (200 + i)) for i in range(50)]
    assert q.validate(tag(ok), q.SENSOR_RULES, "capteurs", "ok")["success"]
    report = q.validate(tag(broken), q.SENSOR_RULES, "capteurs", "casse")
    assert not report["success"] and any("status" in f for f in report["failed"])
    assert list(tmp_path.rglob("index.html"))
    assert q.validate(tag(good * 3), q.SENSOR_RULES, "capteurs", "rejeu")["success"]      # rejeu relancé : pas de blocage


def test_conformite_restriction_et_capteur_dormant(spark, bays):
    grid = spark.createDataFrame([(100, 1, 14, "payant", 120)],
                                 "zone_id INT, dow INT, hour INT, restriction_type STRING, max_stay_minutes INT")
    df = spark.createDataFrame([sensor(), sensor(kerbside_id=2, status_since=NOW - timedelta(days=30))], SENSOR_DDL)
    out = {r.kerbside_id: r for r in s.conform_sensors(s.prepare_sensors(df, bays), grid).collect()}
    assert (out[1].dow, out[1].hour, out[1].restriction_type, out[1].max_stay_minutes) == (1, 14, "payant", 120)
    assert out[1].is_occupied and out[1].is_active_sensor
    assert (out[2].restriction_type, out[2].max_stay_minutes, out[2].is_active_sensor) == ("aucune", 480, False)


def test_json_illisible_rejete_et_non_perdu(spark, bays):
    df = spark.createDataFrame([("pas du json", NOW)], "value STRING, _ingested_at TIMESTAMP")
    row = q.tag(s.prepare_sensors(s.from_stream(df), bays), q.SENSOR_RULES, ["kerbside_id", "observed_at"]).first()
    assert "horodatage_absent" in row.reject_reasons and "place_inconnue" in row.reject_reasons


CDC_DDL = "value STRING, offset LONG, _ingested_at TIMESTAMP, _source STRING"


def event(op, lsn, offset, amount="99.00", plate="1ab-2cd", fine_id=5):
    row = {"fine_id": fine_id, "license_plate": plate, "kerbside_id": 1, "issued_at": "2026-12-20T02:00:00Z",
           "offence": "x", "amount_aud": amount, "officer_id": "AGT-0001"}
    empty = dict.fromkeys(row) | {"fine_id": fine_id}
    return (json.dumps({"before": empty if op == "d" else None, "after": None if op == "d" else row,
                        "op": op, "ts_ms": 1, "source": {"lsn": lsn}}), offset, NOW, "kafka:test")


def test_cdc_dernier_etat_et_pseudonymisation(spark, bays):
    rows = [event("c", 10, 1), event("u", 20, 2, "49.50"), (None, 3, NOW, "kafka:test"), event("c", 11, 4, fine_id=6), event("d", 30, 5, fine_id=6)]
    df = s.latest_changes(spark.createDataFrame(rows, CDC_DDL), SALT)
    out = {r.fine_id: r for r in df.collect()}
    assert (out[5].op, float(out[5].amount_aud)) == ("u", 49.5) and out[6].op == "d"
    assert out[5].plate_hash == hashlib.sha256((SALT + "1AB2CD").encode()).hexdigest()
    assert "license_plate" not in df.columns and "officer_id" not in df.columns


def test_amende_negative_rejetee(spark, bays):
    df = s.latest_changes(spark.createDataFrame([event("c", 1, 1, "-99.00")], CDC_DDL), SALT)
    assert q.tag(s.prepare_fines(df, bays), q.FINE_RULES).first().reject_reasons == ["montant_non_positif"]
