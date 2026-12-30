from datetime import datetime, timedelta

import numpy as np

from grid_model import apply_anomalies, build_grid, consumption, day_kind, draw_anomalies, temperature


def test_grid_is_deterministic_and_consistent():
    a, b = build_grid(300, 42), build_grid(300, 42)
    assert a.meters == b.meters and a.buildings == b.buildings
    assert len(a.meters) == 300 and len({m["meter_id"] for m in a.meters}) == 300
    assert {m["building_id"] for m in a.meters} == {x["building_id"] for x in a.buildings}


def test_history_and_stream_see_the_same_weather():
    t = datetime(2026, 7, 1, 14)
    whole = temperature([t - timedelta(hours=1), t], 42)
    assert np.isclose(whole[1], temperature([t], 42)[0])


def test_office_load_is_lower_on_sunday():
    g = build_grid(300, 42)
    wed, sun = datetime(2026, 5, 6, 11), datetime(2026, 5, 10, 11)
    assert (day_kind(wed), day_kind(sun)) == (0, 2)
    k = consumption(g, [wed, sun], np.random.default_rng(0))
    office = g.type_idx == 0
    assert k[1, office].sum() < 0.35 * k[0, office].sum()


def test_anomaly_applies_only_to_its_window():
    k = np.ones((10, 3))
    apply_anomalies(k, [dict(meter=1, start=102, end=105, kind="coupure", factor=0.0)], offset=100)
    assert k[:, 1].tolist() == [1, 1, 0, 0, 0, 1, 1, 1, 1, 1] and k[:, [0, 2]].min() == 1


def test_night_drift_starts_at_22h():
    g, start = build_grid(300, 42), datetime(2026, 7, 1)
    eps = [e for e in draw_anomalies(g, start, 96 * 30, np.random.default_rng(1), 3.0) if e["kind"] == "derive_nocturne"]
    assert eps and all((start + timedelta(minutes=15 * e["start"])).hour == 22 for e in eps)
