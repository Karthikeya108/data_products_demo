# Databricks notebook source
# MAGIC %md
# MAGIC # Gas Market Data Product — end-to-end demo
# MAGIC
# MAGIC End-to-end lifecycle of a data product on Databricks with ODCS contract
# MAGIC enforcement at both the **source** and **publication** boundaries.
# MAGIC
# MAGIC > Scenario: a European gas-supply organization runs a trading
# MAGIC > desk on hubs like TTF, NBP and PSV, and operates underground storage
# MAGIC > across the EU. We turn the raw trade ticks + storage snapshots into
# MAGIC > **three Certified published data products** that downstream teams
# MAGIC > (risk, finance, regulatory) consume — guaranteed by ODCS contracts.
# MAGIC
# MAGIC ## Architecture
# MAGIC ```
# MAGIC   Trading platform CSV ─┐  (1) Source ODCS contract validated as a
# MAGIC                         │      separate job task before bronze
# MAGIC   Storage facility CSV ─┴──>  data_products_demo.landing.files
# MAGIC                                          │
# MAGIC                                          ▼
# MAGIC                            data_products_demo.bronze.*
# MAGIC                                          │
# MAGIC                                          ▼
# MAGIC                            data_products_demo.silver.*
# MAGIC                            │                  │
# MAGIC                            │ (internal only)  │ (published)
# MAGIC                            ▼                  ▼
# MAGIC          data_products_demo.gold      data_products_published.gas_market.*
# MAGIC          (internal_trader_pnl)        ── tagged system.Certified=true
# MAGIC                                       ── (3) validated against ODCS contract
# MAGIC                                           by a SEPARATE job task
# MAGIC
# MAGIC   Contracts:
# MAGIC     source_*    -> /Volumes/data_products_demo/landing/contracts/
# MAGIC     published_* -> /Volumes/data_products_published/gas_market/contracts/
# MAGIC ```
# MAGIC
# MAGIC Key point: a gold table intended for publishing is **created directly**
# MAGIC in `data_products_published.gas_market` — it does not live in the demo
# MAGIC catalog at all. The demo catalog only holds intermediate (bronze,
# MAGIC silver) and internal gold tables.

# COMMAND ----------

# MAGIC %pip install --quiet --index-url https://pypi-proxy.dev.databricks.com/simple pyyaml
# MAGIC %restart_python

# COMMAND ----------

CATALOG_DEMO = "data_products_demo"
CATALOG_PUBLISHED = "data_products_published"
SOURCE_CONTRACTS_VOL = f"/Volumes/{CATALOG_DEMO}/landing/contracts"
PUBLISHED_CONTRACTS_VOL = f"/Volumes/{CATALOG_PUBLISHED}/gas_market/contracts"

# COMMAND ----------

# MAGIC %md ## 1. Landing — source CSVs and source contracts live together

# COMMAND ----------

display(dbutils.fs.ls(f"/Volumes/{CATALOG_DEMO}/landing/files/"))

# COMMAND ----------

display(dbutils.fs.ls(SOURCE_CONTRACTS_VOL))

# COMMAND ----------

# MAGIC %run ../lib/odcs_lib

# COMMAND ----------

source_contract = load_contract(f"{SOURCE_CONTRACTS_VOL}/source_gas_trades.odcs.yaml")
print(contract_summary(source_contract))

# COMMAND ----------

source_result = contract_validator(
    f"/Volumes/{CATALOG_DEMO}/landing/files/gas_trades/", source_contract
)
print(source_result.summary())

# COMMAND ----------

# MAGIC %md ## 2. Medallion in `data_products_demo`
# MAGIC `gold` contains only **internal** marts here — published marts are *not* duplicated in the demo catalog.

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG_DEMO}.bronze"))

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG_DEMO}.silver"))

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG_DEMO}.gold"))

# COMMAND ----------

# MAGIC %md ## 3. Published data products

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG_PUBLISHED}.gas_market"))

# COMMAND ----------

display(dbutils.fs.ls(PUBLISHED_CONTRACTS_VOL))

# COMMAND ----------

# MAGIC %md ### Certified system tag
# MAGIC Each published table carries the UC system-governed
# MAGIC `system.certification_status = certified` tag — that's what drives
# MAGIC the green Certified badge in Catalog Explorer. Alongside it are
# MAGIC `data_product_*` tags for contract tracking.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT table_name, tag_name, tag_value
        FROM {CATALOG_PUBLISHED}.information_schema.table_tags
        WHERE schema_name = 'gas_market'
        ORDER BY table_name, tag_name
        """
    )
)

# COMMAND ----------

# MAGIC %md ### Published contract — full ODCS yaml

# COMMAND ----------

published_contract = load_contract(
    f"{PUBLISHED_CONTRACTS_VOL}/published_daily_portfolio_position.odcs.yaml"
)
print(contract_summary(published_contract))

# COMMAND ----------

import yaml

print(yaml.safe_dump(published_contract, sort_keys=False, default_flow_style=False))

# COMMAND ----------

# MAGIC %md ### Live validation of the published table

# COMMAND ----------

published_result = contract_validator(
    f"{CATALOG_PUBLISHED}.gas_market.daily_portfolio_position", published_contract
)
print(published_result.summary())
for issue in published_result.issues:
    print(f"  [{issue.severity}] {issue.rule}: {issue.message}")

# COMMAND ----------

# MAGIC %md ## 4. Reusable: `odcs_contract_generator`
# MAGIC Given any UC table/view, generate a starter ODCS contract.

# COMMAND ----------

generated = odcs_contract_generator(
    f"{CATALOG_PUBLISHED}.gas_market.counterparty_exposure",
    domain="gas-market",
    owner="data-products-team",
)
print(yaml.safe_dump(generated, sort_keys=False, default_flow_style=False))

# COMMAND ----------

# MAGIC %md ## 5. Negative case — a contract violation fails the job
# MAGIC
# MAGIC We build a deliberately broken version of the published table (drops a
# MAGIC required column and adds an out-of-set hub) and run the validator
# MAGIC against the same contract. The contract catches it.

# COMMAND ----------

from pyspark.sql import functions as F

broken = (
    spark.table(f"{CATALOG_PUBLISHED}.gas_market.daily_portfolio_position")
    .drop("trade_count")
    .withColumn("hub", F.lit("UNKNOWN_HUB"))
)

bad_result = contract_validator(broken, published_contract)
print(bad_result.summary())
for issue in bad_result.issues:
    print(f"  [{issue.severity}] {issue.rule}: {issue.message}")

# COMMAND ----------

# MAGIC %md
# MAGIC In a real job task this calls `bad_result.raise_if_failed()` and
# MAGIC aborts the run — preventing broken data from being released to
# MAGIC downstream consumers. That is exactly what
# MAGIC `06_validate_published.py` does as a SEPARATE task in the DAB job
# MAGIC (per CLAUDE.md item 7).

# COMMAND ----------

# MAGIC %md ## 6. SQL-callable governance UC functions
# MAGIC
# MAGIC The Python lib above is the authoritative implementation used by job
# MAGIC tasks. For ad-hoc SQL consumers (BI, analysts, other warehouses) we
# MAGIC additionally register a parallel surface in
# MAGIC `data_products_demo.governance`:
# MAGIC
# MAGIC - **Python UDFs** that parse ODCS YAML *content*:
# MAGIC   `contract_summary`, `contract_columns`, `contract_quality_rules`
# MAGIC - **SQL Stored Procedure** that validates a UC table against a contract:
# MAGIC   `validate_published_table(table_fqn, contract_path)`
# MAGIC
# MAGIC Together they let any DBSQL user introspect and enforce contracts
# MAGIC without depending on the Python lib.

# COMMAND ----------

display(spark.sql("SHOW USER FUNCTIONS IN data_products_demo.governance"))

# COMMAND ----------

# MAGIC %md ### Browse the contract from SQL

# COMMAND ----------

display(
    spark.sql(
        """
        WITH yaml_text AS (
          SELECT array_join(collect_list(value), char(10)) AS y
          FROM read_files(
            '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml',
            format => 'text'
          )
        )
        SELECT data_products_demo.governance.contract_summary(y) AS summary
        FROM yaml_text
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        WITH yaml_text AS (
          SELECT array_join(collect_list(value), char(10)) AS y
          FROM read_files(
            '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml',
            format => 'text'
          )
        )
        SELECT c.column_name, c.logical_type, c.physical_type, c.required, c.description
        FROM yaml_text
        LATERAL VIEW EXPLODE(data_products_demo.governance.contract_columns(y)) AS c
        """
    )
)

# COMMAND ----------

display(
    spark.sql(
        """
        WITH yaml_text AS (
          SELECT array_join(collect_list(value), char(10)) AS y
          FROM read_files(
            '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml',
            format => 'text'
          )
        )
        SELECT r.rule, r.target_column, r.params
        FROM yaml_text
        LATERAL VIEW EXPLODE(data_products_demo.governance.contract_quality_rules(y)) AS r
        """
    )
)

# COMMAND ----------

# MAGIC %md ### Validate from SQL via the stored procedure
# MAGIC The procedure loads the contract via `read_files` + `EXECUTE IMMEDIATE` and runs each rule via dynamic SQL. Raises `USER_RAISED_EXCEPTION` on failure.

# COMMAND ----------

spark.sql(
    """
    CALL data_products_demo.governance.validate_published_table(
      'data_products_published.gas_market.daily_portfolio_position',
      '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml'
    )
    """
)
print("Procedure passed: data_products_published.gas_market.daily_portfolio_position")

# COMMAND ----------

# MAGIC %md ### Negative case via the procedure
# MAGIC We materialize a broken copy with an out-of-set hub, call the procedure, and catch the raised exception.

# COMMAND ----------

spark.sql(
    """
    CREATE OR REPLACE TABLE data_products_demo.governance._broken_demo AS
    SELECT trade_date, 'UNKNOWN_HUB' AS hub, country, counterparty,
           gross_buy_mwh, gross_sell_mwh, net_position_mwh,
           gross_notional_eur, trade_count
    FROM data_products_published.gas_market.daily_portfolio_position
    """
)

try:
    spark.sql(
        """
        CALL data_products_demo.governance.validate_published_table(
          'data_products_demo.governance._broken_demo',
          '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml'
        )
        """
    )
    print("UNEXPECTED PASS")
except Exception as e:
    print(f"Caught expected failure:\n  {str(e)[:400]}")
finally:
    spark.sql("DROP TABLE IF EXISTS data_products_demo.governance._broken_demo")

# COMMAND ----------

# MAGIC %md ## Where to look next
# MAGIC - Job definition: `resources/data_product_pipeline.job.yml`
# MAGIC - Mart builders: `src/lib/gold_marts.py`
# MAGIC - Contract lib (Python, Spark-side): `src/lib/odcs_lib.py`
# MAGIC - Governance UC functions: `src/notebooks/07_register_uc_functions.py`
# MAGIC - Source contracts: `/Volumes/data_products_demo/landing/contracts/`
# MAGIC - Published contracts: `/Volumes/data_products_published/gas_market/contracts/`
