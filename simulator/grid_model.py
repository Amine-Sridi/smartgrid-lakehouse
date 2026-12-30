"""Modèle de consommation du réseau simulé.

Le même modèle produit l'historique (batch) et le flux (temps réel) : les deux couches
de l'architecture Lambda décrivent donc la même réalité et peuvent être rapprochées.

Puissance d'un compteur = puissance nominale x profil horaire x effet température x bruit.
Une mesure = énergie (kWh) consommée pendant la tranche de 15 minutes qui commence à event_time.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

SLOT_MINUTES = 15
SLOTS_PER_DAY = 96

BUILDING_TYPES = {
    # type: (nombre relatif, surface min, surface max, W/m2)
    "Bureau": (0.30, 1500, 9000, 32),
    "Résidence": (0.30, 1200, 6000, 18),
    "Enseignement": (0.15, 2500, 12000, 24),
    "Santé": (0.10, 3000, 15000, 45),
    "Commerce": (0.15, 800, 7000, 48),
}
ZONES = ["Centre", "Lac", "Nord", "Sud", "Ouest"]
USAGES = {
    # usage: (part de la puissance, sensibilité à la température)
    "Climatisation": (0.42, 1.0),
    "Éclairage": (0.18, 0.0),
    "Prises": (0.18, 0.0),
    "Équipements": (0.14, 0.0),
    "Services généraux": (0.08, 0.1),
}
# Jours fériés fixes tombant dans la période simulée
HOLIDAYS = {(1, 1), (3, 20), (4, 9), (5, 1), (7, 25)}


def _bump(h, start, end, soft=0.8):
    return 1 / (1 + np.exp(-(h - start) / soft * 2)) * 1 / (1 + np.exp((h - end) / soft * 2))


def daily_shapes() -> np.ndarray:
    """Profils normalisés [type, type_de_jour(0 ouvré, 1 samedi, 2 dimanche/férié), tranche]."""
    h = np.arange(SLOTS_PER_DAY) / 4 + 0.125
    office = 0.10 + 0.90 * _bump(h, 7.8, 18.0) * (1 - 0.15 * _bump(h, 12.3, 13.6, 0.4))
    home = 0.22 + 0.35 * _bump(h, 6.5, 8.8) + 0.78 * _bump(h, 18.3, 23.0)
    school = 0.08 + 0.92 * _bump(h, 7.6, 16.8)
    health = 0.55 + 0.45 * _bump(h, 7.0, 19.5, 1.2)
    shop = 0.12 + 0.88 * _bump(h, 9.0, 20.5)
    flat = lambda s, k: s.min() + (s - s.min()) * k
    return np.stack([
        np.stack([office, flat(office, 0.30), flat(office, 0.06)]),
        np.stack([home, home * 1.08, home * 1.15]),
        np.stack([school, flat(school, 0.35), flat(school, 0.03)]),
        np.stack([health, health * 0.93, health * 0.88]),
        np.stack([shop, shop * 1.12, flat(shop, 0.45)]),
    ])


def is_holiday(d: datetime) -> bool:
    return (d.month, d.day) in HOLIDAYS


def day_kind(d: datetime) -> int:
    if is_holiday(d) or d.weekday() == 6:
        return 2
    return 1 if d.weekday() == 5 else 0


@dataclass
class Grid:
    buildings: list[dict]
    meters: list[dict]
    b_idx: np.ndarray        # indice du bâtiment de chaque compteur
    type_idx: np.ndarray     # type de bâtiment de chaque compteur
    nominal: np.ndarray      # kW
    thermo: np.ndarray       # sensibilité à la température
    seed: int

    @property
    def meter_ids(self):
        return np.array([m["meter_id"] for m in self.meters])

    @property
    def building_ids(self):
        return np.array([m["building_id"] for m in self.meters])


def build_grid(n_meters: int = 300, seed: int = 42) -> Grid:
    """Parc de bâtiments et de compteurs, entièrement déterminé par la graine."""
    rng = np.random.default_rng(seed)
    n_b = max(2, round(n_meters / 7.5))
    types = list(BUILDING_TYPES)
    probs = np.array([BUILDING_TYPES[t][0] for t in types])
    b_types = rng.choice(len(types), n_b, p=probs / probs.sum())
    b_types[: min(len(types), n_b)] = np.arange(min(len(types), n_b))  # chaque type est représenté
    buildings, counters = [], {}
    for i, t in enumerate(b_types):
        name = types[t]
        _, lo, hi, wm2 = BUILDING_TYPES[name]
        surface = int(rng.integers(lo, hi) // 50 * 50)
        counters[name] = counters.get(name, 0) + 1
        buildings.append(dict(
            building_id=f"B{i + 1:03d}", building_name=f"{name} {counters[name]:02d}", building_type=name,
            zone=ZONES[int(rng.integers(len(ZONES)))], surface_m2=surface,
            subscribed_kw=int(np.ceil(surface * wm2 / 1000 * 1.25 / 5) * 5), year_built=int(rng.integers(1975, 2024)),
        ))
    usages = list(USAGES)
    owner = np.sort(np.concatenate([np.repeat(np.arange(n_b), len(usages)),
                                    rng.integers(0, n_b, max(0, n_meters - n_b * len(usages)))]))[:n_meters]
    meters, b_idx, type_idx, nominal, thermo = [], [], [], [], []
    pos: dict[int, int] = {}
    per_b = np.bincount(owner, minlength=n_b)
    for k, b in enumerate(owner):
        j = pos.get(b, 0)
        pos[b] = j + 1
        usage = usages[j % len(usages)]
        share, sens = USAGES[usage]
        same = sum(1 for q in range(per_b[b]) if usages[q % len(usages)] == usage)
        wm2 = BUILDING_TYPES[types[b_types[b]]][3]
        kw = buildings[b]["surface_m2"] * wm2 / 1000 * share / same * rng.uniform(0.85, 1.15)
        meters.append(dict(meter_id=f"M{k + 1:05d}", building_id=buildings[b]["building_id"], usage=usage,
                           nominal_kw=round(float(kw), 2),
                           installed_on=str((datetime(2016, 1, 1) + timedelta(days=int(rng.integers(0, 3400)))).date())))
        b_idx.append(b); type_idx.append(b_types[b]); nominal.append(kw); thermo.append(sens)
    return Grid(buildings, meters, np.array(b_idx), np.array(type_idx), np.array(nominal), np.array(thermo), seed)


def temperature(ts: list[datetime], seed: int) -> np.ndarray:
    """Température extérieure (degC) : saison + cycle journalier + variations lentes de la météo.

    Calculée en forme close pour que l'historique et le flux obtiennent la même météo à la même date."""
    t0 = datetime(2026, 1, 1)
    d = np.array([(t - t0).total_seconds() / 86400 for t in ts])
    hour = (d % 1) * 24
    season = 19.5 - 8.5 * np.cos(2 * np.pi * (d - 25) / 365)
    diurnal = 4.2 * np.sin(2 * np.pi * (hour - 9) / 24)
    ph = np.random.default_rng(seed + 7).uniform(0, 2 * np.pi, 5)
    weather = sum(a * np.sin(2 * np.pi * d / p + f) for a, p, f in zip((1.6, 1.3, 1.0, 0.7, 0.5), (23.0, 11.3, 6.7, 3.9, 2.3), ph))
    return season + diurnal + weather


def consumption(grid: Grid, ts: list[datetime], rng: np.random.Generator) -> np.ndarray:
    """Matrice kWh [instant, compteur], sans défaut ni anomalie."""
    shapes = daily_shapes()
    kinds = np.array([day_kind(t) for t in ts])
    slots = np.array([(t.hour * 60 + t.minute) // SLOT_MINUTES for t in ts])
    shape = shapes[grid.type_idx[None, :], kinds[:, None], slots[:, None]]
    temp = temperature(ts, grid.seed)
    # la climatisation réagit au-dessus de 23 degC, le chauffage en dessous de 15 degC
    need = 0.30 + 0.085 * np.clip(temp - 23, 0, None) + 0.045 * np.clip(15 - temp, 0, None)
    thermal = 1 + grid.thermo[None, :] * (need[:, None] - 1)
    noise = np.exp(rng.normal(0, 0.09, shape.shape))
    kw = grid.nominal[None, :] * 0.72 * shape * thermal * noise
    return np.maximum(kw, 0.004) * SLOT_MINUTES / 60


def electrical(kwh: np.ndarray, rng: np.random.Generator):
    """Tension, intensité et facteur de puissance cohérents avec l'énergie."""
    kw = kwh * 60 / SLOT_MINUTES
    volt = rng.normal(230, 2.2, kwh.shape)
    pf = np.clip(rng.normal(0.93, 0.02, kwh.shape), 0.75, 1)
    return volt, kw * 1000 / (volt * pf), pf


ANOMALY_KINDS = ("surconsommation", "derive_nocturne", "coupure")


def draw_anomalies(grid: Grid, start: datetime, n_slots: int, rng: np.random.Generator, per_meter_month=1.0) -> list[dict]:
    """Tire des épisodes d'anomalies étiquetés (vérité terrain, jamais lue par les pipelines)."""
    n = rng.poisson(len(grid.meters) * n_slots / SLOTS_PER_DAY / 30 * per_meter_month)
    out = []
    for _ in range(n):
        kind = ANOMALY_KINDS[int(rng.choice(3, p=[0.5, 0.25, 0.25]))]
        m = int(rng.integers(len(grid.meters)))
        s = int(rng.integers(n_slots))
        if kind == "surconsommation":
            length, factor = int(rng.integers(4, 17)), float(rng.uniform(1.8, 4.5))
        elif kind == "coupure":
            length, factor = int(rng.integers(8, 49)), 0.0
        else:  # l'équipement reste allumé toute la nuit (22 h - 5 h)
            day0 = datetime(start.year, start.month, start.day)
            day = (start + timedelta(minutes=SLOT_MINUTES * s) - day0).days
            s = int(((day0 + timedelta(days=day, hours=22)) - start).total_seconds() // (60 * SLOT_MINUTES))
            length, factor = 28, float(rng.uniform(2.5, 6.0))
        if s < 0 or s >= n_slots:
            continue
        out.append(dict(meter=m, start=s, end=min(n_slots, s + length), kind=kind, factor=factor))
    return out


def apply_anomalies(kwh: np.ndarray, episodes: list[dict], offset: int = 0) -> None:
    """Applique les épisodes sur une matrice dont la ligne 0 correspond à la tranche `offset`."""
    for e in episodes:
        a, b = max(0, e["start"] - offset), min(len(kwh), e["end"] - offset)
        if a < b:
            kwh[a:b, e["meter"]] *= e["factor"]


def env_grid() -> tuple[Grid, datetime, datetime, int]:
    seed = int(os.getenv("GRID_SEED", 42))
    grid = build_grid(int(os.getenv("GRID_METERS", 300)), seed)
    start = datetime.fromisoformat(os.getenv("GRID_START", "2026-01-01"))
    end = datetime.fromisoformat(os.getenv("GRID_END", "2026-07-01"))
    return grid, start, end, seed
