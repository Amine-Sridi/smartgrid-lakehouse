"""Simule les compteurs communicants : publie les mesures dans Kafka.

Le temps est accéléré : une tranche de 15 minutes simulée toutes les TICK_SECONDS secondes.
Le flux reprend exactement là où l'historique s'arrête et reprend sa position après un redémarrage.
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.insert(0, str(Path(__file__).parent))
from grid_model import SLOT_MINUTES, SLOTS_PER_DAY, apply_anomalies, consumption, draw_anomalies, electrical, env_grid

TOPIC = os.getenv("TOPIC", "meter-readings")
DATA = Path(os.getenv("DATA_DIR", "/data"))
CHUNK_DAYS = 30


def ensure_topic(bootstrap: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if TOPIC not in admin.list_topics(timeout=30).topics:
        for f in admin.create_topics([NewTopic(TOPIC, 6, 1, config={"retention.ms": str(7 * 86400_000)})]).values():
            f.result()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--tick-seconds", type=float, default=float(os.getenv("TICK_SECONDS", 2)), help="0 = vitesse maximale")
    p.add_argument("--slots", type=int, default=0, help="nombre de tranches à émettre (0 = sans fin)")
    p.add_argument("--reset", action="store_true", help="repart de la fin de l'historique")
    a = p.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
    grid, _, origin, seed = env_grid()
    ensure_topic(bootstrap)
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 20,
                         "compression.type": "lz4", "queue.buffering.max.messages": 500_000})
    DATA.mkdir(parents=True, exist_ok=True)
    state = DATA / "simulator_state.json"
    pos = 0 if a.reset or not state.exists() else json.loads(state.read_text())["next_slot"]
    truth = DATA / "truth" / "anomalies_stream.csv"
    truth.parent.mkdir(parents=True, exist_ok=True)
    if pos == 0:
        truth.write_text("meter_id,start_time,end_time,kind,factor\n")
    mids, bids = grid.meter_ids, grid.building_ids
    late: list[tuple[int, str, bytes]] = []
    chunk, episodes, sent, t0, first = -1, [], 0, time.time(), pos

    def send(key: str, payload: bytes) -> None:
        nonlocal sent
        while True:
            try:
                producer.produce(TOPIC, key=key, value=payload)
                break
            except BufferError:
                producer.poll(0.1)
        sent += 1

    while not a.slots or pos < first + a.slots:
        tick = time.time()
        if pos // (CHUNK_DAYS * SLOTS_PER_DAY) != chunk:  # nouvelle période : nouveaux épisodes d'anomalies
            chunk = pos // (CHUNK_DAYS * SLOTS_PER_DAY)
            base = chunk * CHUNK_DAYS * SLOTS_PER_DAY
            begin = origin + timedelta(minutes=SLOT_MINUTES * base)
            episodes = draw_anomalies(grid, begin, CHUNK_DAYS * SLOTS_PER_DAY, np.random.default_rng(seed + 1000 + chunk), 3.0)
            for e in episodes:
                e["start"] += base; e["end"] += base
            with truth.open("a", newline="") as f:
                w = csv.writer(f)
                for e in episodes:
                    w.writerow([mids[e["meter"]], *((origin + timedelta(minutes=15 * e[k])).isoformat() for k in ("start", "end")),
                                e["kind"], round(e["factor"], 3)])
        rng = np.random.default_rng([seed, 99, pos])
        ts = origin + timedelta(minutes=SLOT_MINUTES * pos)
        kwh = consumption(grid, [ts], rng)
        apply_anomalies(kwh, episodes, pos)
        volt, amp, pf = electrical(kwh, rng)
        u = rng.random((4, len(mids)))
        iso = ts.strftime("%Y-%m-%dT%H:%M:%S")
        for i in range(len(mids)):
            value = round(float(kwh[0, i]), 4)
            if u[0, i] < 0.002:
                value = None
            elif u[0, i] < 0.0025:
                value = -value - 0.001
            msg = json.dumps(dict(meter_id=str(mids[i]), building_id=str(bids[i]), event_time=iso, consumption_kwh=value,
                                  voltage_v=round(float(volt[0, i]), 1), current_a=round(float(amp[0, i]), 2),
                                  power_factor=round(float(pf[0, i]), 3), sent_at=int(time.time() * 1000))).encode()
            if u[1, i] < 0.01:  # 1 % des mesures arrivent avec 1 à 3 tranches de retard
                late.append((pos + 1 + int(u[2, i] * 3), str(mids[i]), msg))
                continue
            send(str(mids[i]), msg)
            if u[3, i] < 0.005:  # 0,5 % de doublons (réémission après perte d'accusé de réception)
                send(str(mids[i]), msg)
        for item in [x for x in late if x[0] <= pos]:
            send(item[1], item[2])
            late.remove(item)
        producer.poll(0)
        pos += 1
        if pos % 24 == 0 or a.tick_seconds:
            producer.flush(10)
            state.write_text(json.dumps({"next_slot": pos}))
        if pos % SLOTS_PER_DAY == 0:
            print(f"{ts:%Y-%m-%d} terminé, {sent:,} messages, {sent / (time.time() - t0):,.0f} msg/s", flush=True)
        if a.tick_seconds:
            time.sleep(max(0, a.tick_seconds - (time.time() - tick)))
    for item in late:
        send(item[1], item[2])
    producer.flush(30)
    state.write_text(json.dumps({"next_slot": pos}))
    print(f"{sent:,} messages en {time.time() - t0:.1f} s ({sent / (time.time() - t0):,.0f} msg/s)")


if __name__ == "__main__":
    main()
