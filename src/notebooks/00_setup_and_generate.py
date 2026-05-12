# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup & generate source data
# MAGIC
# MAGIC Idempotent setup task. Creates the catalogs/schemas/volumes used by the
# MAGIC demo, generates synthetic gas trading + storage source CSVs into the
# MAGIC landing volume, and uploads the ODCS contracts (both source and
# MAGIC published-table contracts) into the contracts volume.

# COMMAND ----------

# MAGIC %pip install --quiet --index-url https://pypi-proxy.dev.databricks.com/simple pyyaml
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
dbutils.widgets.text("catalog_published", "data_products_published")
dbutils.widgets.text("start_date", "2026-02-01")
dbutils.widgets.text("end_date", "2026-04-30")

CATALOG_DEMO = dbutils.widgets.get("catalog_demo")
CATALOG_PUBLISHED = dbutils.widgets.get("catalog_published")
START_DATE = dbutils.widgets.get("start_date")
END_DATE = dbutils.widgets.get("end_date")

print(f"catalog_demo       = {CATALOG_DEMO}")
print(f"catalog_published  = {CATALOG_PUBLISHED}")
print(f"date range         = {START_DATE} -> {END_DATE}")

# COMMAND ----------
# MAGIC %md ## Catalogs, schemas, volumes

# COMMAND ----------

for schema in ("landing", "bronze", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_DEMO}.{schema}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_PUBLISHED}.gas_market")

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {CATALOG_DEMO}.landing.files "
    f"COMMENT 'Landing zone for raw source CSV files'"
)
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {CATALOG_DEMO}.landing.contracts "
    f"COMMENT 'ODCS contracts for source-system data validated before ingestion'"
)
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {CATALOG_PUBLISHED}.gas_market.contracts "
    f"COMMENT 'ODCS contracts for published gas-market data products'"
)

print("Catalogs / schemas / volumes ready")

# COMMAND ----------
# MAGIC %md ## Generate source CSVs into the landing volume

# COMMAND ----------

# MAGIC %run ../lib/data_gen

# COMMAND ----------

from datetime import date

LANDING = f"/Volumes/{CATALOG_DEMO}/landing/files"
trades_path = f"{LANDING}/gas_trades/gas_trades.csv"
storage_path = f"{LANDING}/storage_inventory/storage_inventory.csv"

start = date.fromisoformat(START_DATE)
end = date.fromisoformat(END_DATE)

trade_rows = generate_gas_trades(trades_path, start=start, end=end)
storage_rows = generate_storage_inventory(storage_path, start=start, end=end)

print(f"Wrote {trade_rows:,} gas trades to {trades_path}")
print(f"Wrote {storage_rows:,} storage snapshots to {storage_path}")

# COMMAND ----------
# MAGIC %md ## Copy ODCS contracts into the right volumes
# MAGIC
# MAGIC - `source_*.odcs.yaml` -> `/Volumes/data_products_demo/landing/contracts/`
# MAGIC   (lives next to the raw data they describe)
# MAGIC - `published_*.odcs.yaml` -> `/Volumes/data_products_published/gas_market/contracts/`
# MAGIC   (lives with the published data products)

# COMMAND ----------

import os
import shutil

SOURCE_CONTRACTS_VOL = f"/Volumes/{CATALOG_DEMO}/landing/contracts"
PUBLISHED_CONTRACTS_VOL = f"/Volumes/{CATALOG_PUBLISHED}/gas_market/contracts"
os.makedirs(SOURCE_CONTRACTS_VOL, exist_ok=True)
os.makedirs(PUBLISHED_CONTRACTS_VOL, exist_ok=True)

notebook_path = (
    dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
)
contracts_src = os.path.normpath(
    "/Workspace" + os.path.dirname(os.path.dirname(notebook_path)) + "/../contracts"
)

src_copied: list[str] = []
pub_copied: list[str] = []
# Clean stale contracts (e.g. source contracts that used to live in the
# published volume before this restructure) so the layout is unambiguous.
for stale in os.listdir(PUBLISHED_CONTRACTS_VOL):
    if stale.startswith("source_") and stale.endswith(".odcs.yaml"):
        os.remove(os.path.join(PUBLISHED_CONTRACTS_VOL, stale))

for fname in sorted(os.listdir(contracts_src)):
    if not fname.endswith(".odcs.yaml"):
        continue
    src = os.path.join(contracts_src, fname)
    if fname.startswith("source_"):
        dst = os.path.join(SOURCE_CONTRACTS_VOL, fname)
        shutil.copyfile(src, dst)
        src_copied.append(fname)
    elif fname.startswith("published_"):
        dst = os.path.join(PUBLISHED_CONTRACTS_VOL, fname)
        shutil.copyfile(src, dst)
        pub_copied.append(fname)

print(f"Source contracts -> {SOURCE_CONTRACTS_VOL}:")
for f in src_copied:
    print(f"  - {f}")
print(f"Published contracts -> {PUBLISHED_CONTRACTS_VOL}:")
for f in pub_copied:
    print(f"  - {f}")

# COMMAND ----------

dbutils.notebook.exit(
    f"setup_complete trades={trade_rows} storage={storage_rows} "
    f"source_contracts={len(src_copied)} published_contracts={len(pub_copied)}"
)
