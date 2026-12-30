"""Génère l'historique : un CSV brut par mois, la météo, la vérité terrain et le référentiel PostgreSQL.

Les défauts typiques d'une télérelève sont injectés volontairement (doublons, valeurs manquantes ou
aberrantes, compteurs inconnus, horodatages illisibles) : la couche Silver doit les traiter.
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).parent))
from grid_model import SLOT_MINUTES, apply_anomalies, consumption, draw_anomalies, electrical, env_grid, temperature

OUT = Path(os.getenv("DATA_DIR", "/data"))
RATES = dict(duplicate=0.004, missing=0.002, negative=0.0005, voltage=0.0005, unknown=0.0002, bad_time=0.0002)


def month_chunks(start: datetime, end: datetime):
    a = start
    while a < end:
        b = min(end, (a.replace(day=1) + timedelta(days=32)).replace(day=1))
        yield a, b
        a = b


def main() -> None:
    grid, start, end, seed = env_grid()
    rng = np.random.default_rng(seed + 1)
    n_slots = int((end - start).total_seconds() // (60 * SLOT_MINUTES))
    episodes = draw_anomalies(grid, start, n_slots, rng)
    mids, bids = grid.meter_ids, grid.building_ids
    t0, total, injected, size = time.time(), 0, dict.fromkeys(RATES, 0), 0
    (OUT / "truth").mkdir(parents=True, exist_ok=True)

    for a, b in month_chunks(start, end):
        ts = [a + timedelta(minutes=SLOT_MINUTES * i) for i in range(int((b - a).total_seconds() // (60 * SLOT_MINUTES)))]
        offset = int((a - start).total_seconds() // (60 * SLOT_MINUTES))
        kwh = consumption(grid, ts, rng)
        apply_anomalies(kwh, episodes, offset)
        volt, amp, pf = electrical(kwh, rng)
        n = kwh.size
        df = pl.DataFrame({
            "meter_id": np.tile(mids, len(ts)), "building_id": np.tile(bids, len(ts)),
            "event_time": np.repeat(np.array([t.strftime("%Y-%m-%dT%H:%M:%S") for t in ts]), len(mids)),
            "consumption_kwh": kwh.ravel().round(4), "voltage_v": volt.ravel().round(1),
            "current_a": amp.ravel().round(2), "power_factor": pf.ravel().round(3),
        })
        pick = {k: rng.random(n) < r for k, r in RATES.items()}
        for k, v in pick.items():
            injected[k] += int(v.sum())
        df = df.with_columns(
            pl.when(pl.Series(pick["missing"])).then(None).when(pl.Series(pick["negative"])).then(-pl.col("consumption_kwh") - 0.001)
              .otherwise(pl.col("consumption_kwh")).alias("consumption_kwh"),
            pl.when(pl.Series(pick["voltage"])).then(pl.lit(999.9)).otherwise(pl.col("voltage_v")).alias("voltage_v"),
            pl.when(pl.Series(pick["unknown"])).then(pl.lit("M99999")).otherwise(pl.col("meter_id")).alias("meter_id"),
            pl.when(pl.Series(pick["bad_time"])).then(pl.lit("1970-01-01 ??")).otherwise(pl.col("event_time")).alias("event_time"),
        )
        df = pl.concat([df, df.filter(pl.Series(pick["duplicate"]))])
        path = OUT / "landing" / "readings" / f"readings_{a:%Y-%m}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        df.write_csv(path)
        total += df.height
        size += path.stat().st_size
        print(f"{path.name}: {df.height:,} lignes, {path.stat().st_size / 1e6:.1f} Mo", flush=True)

    # la station météo continue d'émettre pendant le flux : 180 jours de plus que l'historique des compteurs
    hours = [start + timedelta(hours=i) for i in range(n_slots // 4 + 180 * 24)]
    (OUT / "landing" / "weather").mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"hour_start": [h.strftime("%Y-%m-%dT%H:%M:%S") for h in hours],
                  "temperature_c": temperature(hours, seed).round(2)}).write_csv(OUT / "landing" / "weather" / "weather.csv")
    pl.DataFrame([dict(meter_id=str(mids[e["meter"]]), start_time=(start + timedelta(minutes=15 * e["start"])).isoformat(),
                       end_time=(start + timedelta(minutes=15 * e["end"])).isoformat(), kind=e["kind"], factor=round(e["factor"], 3))
                  for e in episodes]).write_csv(OUT / "truth" / "anomalies_history.csv")
    stats = dict(rows=total, bytes=size, megabytes=round(size / 1e6, 1), buildings=len(grid.buildings), meters=len(grid.meters),
                 start=str(start), end=str(end), injected=injected, anomaly_episodes=len(episodes), seconds=round(time.time() - t0, 1))
    (OUT / "generation_stats.json").write_text(json.dumps(stats, indent=2))
    print(json.dumps(stats))

    dsn = os.getenv("PG_DSN")
    if dsn:
        import psycopg2
        from psycopg2.extras import execute_values
        with psycopg2.connect(dsn) as c, c.cursor() as cur:
            cur.execute("TRUNCATE meters, buildings")
            for table, rows in (("buildings", grid.buildings), ("meters", grid.meters)):
                cols = list(rows[0])
                execute_values(cur, f"INSERT INTO {table} ({','.join(cols)}) VALUES %s", [tuple(r[c] for c in cols) for r in rows])
        print(f"PostgreSQL : {len(grid.buildings)} bâtiments, {len(grid.meters)} compteurs")


if __name__ == "__main__":
    main()
