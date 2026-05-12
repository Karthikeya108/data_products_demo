# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic gas market data generator
# MAGIC
# MAGIC Generates two source CSV datasets dropped into the landing volume:
# MAGIC - `gas_trades.csv`: daily gas trades across major European hubs (TTF, NBP,
# MAGIC   PSV, NCG, THE)
# MAGIC - `storage_inventory.csv`: daily storage facility fill levels across EU
# MAGIC   underground storage sites
# MAGIC
# MAGIC The generator is deterministic (seeded) so the demo is reproducible.

# COMMAND ----------

import csv
import os
import random
from datetime import date, timedelta

HUBS = [
    ("TTF", "NL"),
    ("NBP", "GB"),
    ("PSV", "IT"),
    ("NCG", "DE"),
    ("THE", "DE"),
    ("CEGH", "AT"),
    ("PEG", "FR"),
]

COUNTERPARTIES = [
    "SHELL_EU",
    "EQUINOR",
    "BP_GAS",
    "TOTALENERGIES",
    "ENI_TRADING",
    "RWE_SUPPLY",
    "VITOL",
    "GUNVOR",
    "TRAFIGURA",
    "ENGIE_GLOBAL",
    "UNIPER",
    "EDF_TRADING",
]

DESKS = ["NW_EUROPE", "SOUTH_EUROPE", "CENTRAL_EUROPE", "LNG"]
TRADER_IDS = [f"T{1000 + i}" for i in range(24)]

FACILITIES = [
    ("REHDEN", "Rehden", "DE", 4_000_000),
    ("ETZEL", "Etzel", "DE", 2_400_000),
    ("HAIDACH", "Haidach", "AT", 3_300_000),
    ("BERGERMEER", "Bergermeer", "NL", 4_600_000),
    ("NORG", "Norg (Langelo)", "NL", 7_000_000),
    ("ROUGH", "Rough", "GB", 5_400_000),
    ("CHIREN", "Chiren", "BG", 600_000),
    ("KASIMOV", "Kasimov-EU", "PL", 1_800_000),
    ("BANATSKI", "Banatski Dvor", "RS", 450_000),
    ("CORTEMAGGIORE", "Cortemaggiore", "IT", 1_500_000),
]


def _daterange(start: date, end: date):
    cur = start
    while cur <= end:
        yield cur
        cur = cur + timedelta(days=1)


def generate_gas_trades(out_path: str, *, start: date, end: date, seed: int = 42) -> int:
    """Write a CSV of daily gas trades. Returns the row count."""
    rng = random.Random(seed)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    rows = 0
    with open(out_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "trade_id",
                "trade_date",
                "settlement_date",
                "counterparty",
                "hub",
                "country",
                "buy_sell",
                "volume_mwh",
                "price_eur_mwh",
                "trader_id",
                "desk",
            ]
        )
        trade_id = 100000
        for d in _daterange(start, end):
            # Skip weekends — gas trading still happens but lighter; keep simple
            if d.weekday() >= 5:
                trades_today = rng.randint(8, 18)
            else:
                trades_today = rng.randint(40, 75)
            for _ in range(trades_today):
                trade_id += 1
                hub, country = rng.choice(HUBS)
                cp = rng.choice(COUNTERPARTIES)
                bs = rng.choice(["BUY", "SELL"])
                vol = rng.choice([1000, 2500, 5000, 7500, 10000, 25000, 50000])
                base = {
                    "TTF": 32.5,
                    "NBP": 31.0,
                    "PSV": 33.8,
                    "NCG": 32.2,
                    "THE": 32.4,
                    "CEGH": 33.0,
                    "PEG": 33.4,
                }[hub]
                price = round(base + rng.gauss(0, 1.8), 3)
                trader = rng.choice(TRADER_IDS)
                desk = rng.choice(DESKS)
                settle = d + timedelta(days=rng.choice([1, 2, 3]))
                w.writerow(
                    [
                        f"TRD{trade_id}",
                        d.isoformat(),
                        settle.isoformat(),
                        cp,
                        hub,
                        country,
                        bs,
                        vol,
                        price,
                        trader,
                        desk,
                    ]
                )
                rows += 1
    return rows


def generate_storage_inventory(
    out_path: str, *, start: date, end: date, seed: int = 7
) -> int:
    """Write a CSV of daily storage facility inventory levels."""
    rng = random.Random(seed)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    levels = {fid: rng.uniform(0.45, 0.85) for fid, *_ in FACILITIES}
    rows = 0
    with open(out_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "snapshot_date",
                "facility_id",
                "facility_name",
                "country",
                "capacity_mwh",
                "working_gas_mwh",
                "injection_mwh",
                "withdrawal_mwh",
            ]
        )
        for d in _daterange(start, end):
            # Seasonality: inject Apr-Sep, withdraw Oct-Mar
            inject_season = d.month in (4, 5, 6, 7, 8, 9)
            for fid, fname, country, capacity in FACILITIES:
                lvl = levels[fid]
                if inject_season:
                    delta = rng.uniform(0.003, 0.012)
                    lvl = min(0.97, lvl + delta)
                    inj = int(capacity * delta)
                    wdr = int(capacity * rng.uniform(0.0, 0.002))
                else:
                    delta = rng.uniform(0.004, 0.015)
                    lvl = max(0.10, lvl - delta)
                    wdr = int(capacity * delta)
                    inj = int(capacity * rng.uniform(0.0, 0.002))
                levels[fid] = lvl
                working = int(capacity * lvl)
                w.writerow(
                    [
                        d.isoformat(),
                        fid,
                        fname,
                        country,
                        capacity,
                        working,
                        inj,
                        wdr,
                    ]
                )
                rows += 1
    return rows
