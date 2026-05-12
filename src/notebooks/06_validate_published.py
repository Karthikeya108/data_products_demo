# Databricks notebook source
# MAGIC %md
# MAGIC # 06 — Validate a published table against its ODCS contract
# MAGIC
# MAGIC Separate task per CLAUDE.md: failing the contract fails this task and
# MAGIC therefore the job. Run *after* the publish task; downstream consumers
# MAGIC only see the table once this passes.

# COMMAND ----------

# MAGIC %pip install --quiet --index-url https://pypi-proxy.dev.databricks.com/simple pyyaml
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog_published", "data_products_published")
dbutils.widgets.text("table_name", "daily_portfolio_position")

CATALOG_PUBLISHED = dbutils.widgets.get("catalog_published")
TABLE = dbutils.widgets.get("table_name")

TABLE_FQN = f"{CATALOG_PUBLISHED}.gas_market.{TABLE}"
CONTRACT_PATH = (
    f"/Volumes/{CATALOG_PUBLISHED}/gas_market/contracts/published_{TABLE}.odcs.yaml"
)

# COMMAND ----------

# MAGIC %run ../lib/odcs_lib

# COMMAND ----------

contract = load_contract(CONTRACT_PATH)
print("Validating against:", contract_summary(contract))
print("Table:", TABLE_FQN)

# COMMAND ----------

result = contract_validator(TABLE_FQN, contract)
print(result.summary())
for issue in result.issues:
    print(f"  [{issue.severity}] {issue.rule}: {issue.message}")

# COMMAND ----------

import json

display(
    spark.createDataFrame(
        [(json.dumps(result.to_dict(), default=str),)], ["validation_result"]
    )
)

# COMMAND ----------

result.raise_if_failed()
dbutils.notebook.exit(
    f"validation_passed table={TABLE_FQN} contract={contract['name']}@{contract['version']}"
)
