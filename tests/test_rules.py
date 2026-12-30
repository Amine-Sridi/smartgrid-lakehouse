from datetime import datetime

from pyspark.sql import functions as F

from common import day_type, parse_readings, peer_context, reject_reason, with_detection

RAW = "meter_id string, building_id string, event_time string, consumption_kwh string, voltage_v string, current_a string, power_factor string"


def reasons(spark, rows):
    df = parse_readings(spark.createDataFrame([(m, "B001", t, k, v, "1", "0.9") for m, t, k, v in rows], RAW))
    return [r[0] for r in df.select(reject_reason(F.col("meter_id") != "M99999")).collect()]


def test_reject_reasons(spark):
    ok = "2026-05-01T10:00:00"
    assert reasons(spark, [("M1", ok, "1.2", "230"), ("M1", "1970-01-01 ??", "1.2", "230"), ("M99999", ok, "1.2", "230"), ("M1", ok, None, "230"),
                           ("M1", ok, "abc", "230"), ("M1", ok, "-3", "230"), ("M1", ok, "1.2", "999.9"), ("M1", ok, "0", "230")]) == [
        None, "horodatage_illisible", "compteur_inconnu", "consommation_manquante", "consommation_manquante", "consommation_aberrante", "tension_hors_plage", None]


def test_day_type(spark):
    days = [datetime(2026, 5, 6), datetime(2026, 5, 9), datetime(2026, 5, 10), datetime(2026, 5, 1)]  # mercredi, samedi, dimanche, 1er mai
    df = spark.createDataFrame([(d,) for d in days], "t timestamp")
    assert [r[0] for r in df.select(day_type(F.col("t"))).collect()] == ["ouvre", "samedi", "ferie", "ferie"]


def detect(spark, values, hour=14):
    rows = [(f"M{i}", "Climatisation", datetime(2026, 6, 3, hour), v, 1.0, 0.05) for i, v in enumerate(values)]
    df = spark.createDataFrame(rows, "meter_id string, usage string, event_ts timestamp, kwh double, median_kwh double, mad_kwh double")
    out = with_detection(df.join(peer_context(df), ["usage", "event_ts"], "left"))
    return {int(r.meter_id[1:]): r.kind for r in out.collect() if r.kind}


def test_heat_wave_is_not_an_anomaly(spark):
    assert detect(spark, [2.5] * 20) == {}


def test_catch_up_batch_uses_the_context_of_each_slot(spark):
    """Après un arrêt, un micro-lot couvre plusieurs jours : chaque tranche garde son propre contexte."""
    rows = [(f"M{i}", "Climatisation", datetime(2026, 7, d, 14), v, 1.0, 0.05) for d, v in ((1, 1.0), (6, 2.5)) for i in range(20)]
    df = spark.createDataFrame(rows, "meter_id string, usage string, event_ts timestamp, kwh double, median_kwh double, mad_kwh double")
    assert with_detection(df.join(peer_context(df), ["usage", "event_ts"], "left")).where("kind IS NOT NULL").count() == 0


def test_meter_diverging_from_its_peers_is_detected(spark):
    assert detect(spark, [2.5] * 18 + [7.5, 0.0]) == {18: "surconsommation", 19: "coupure"}


def test_same_excess_at_night_is_a_night_drift(spark):
    assert detect(spark, [1.0] * 19 + [4.0], hour=23) == {19: "derive_nocturne"}


def test_too_few_peers_falls_back_to_the_reference(spark):
    assert set(detect(spark, [4.0, 4.0]).values()) == {"surconsommation"}
