# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Validate a source CSV against its ODCS contract
# MAGIC
# MAGIC Per CLAUDE.md item 8: source-system data must satisfy a contract before
# MAGIC being processed. This task fails the job if the CSV violates the
# MAGIC contract — preventing bad data from flowing to bronze.
# MAGIC
# MAGIC Parameterized so the same notebook validates each source CSV.

# COMMAND ----------

# MAGIC %pip install --quiet --index-url https://pypi-proxy.dev.databricks.com/simple pyyaml
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("source_path", "/Volumes/data_products_demo/landing/files/gas_trades/")
dbutils.widgets.text(
    "contract_path",
    "/Volumes/data_products_published/gas_market/contracts/source_gas_trades.odcs.yaml",
)

SOURCE_PATH = dbutils.widgets.get("source_path")
CONTRACT_PATH = dbutils.widgets.get("contract_path")

# COMMAND ----------

# MAGIC %run ../lib/odcs_lib

# COMMAND ----------

contract = load_contract(CONTRACT_PATH)
print("Validating against:", contract_summary(contract))
print("Source:", SOURCE_PATH)

# COMMAND ----------

result = contract_validator(SOURCE_PATH, contract)
print(result.summary())
for issue in result.issues:
    print(f"  [{issue.severity}] {issue.rule}: {issue.message}")

# COMMAND ----------

import json

display(spark.createDataFrame([(json.dumps(result.to_dict(), default=str),)], ["validation_result"]))

# COMMAND ----------

# Fail the task (and therefore the job) if any errors occurred
result.raise_if_failed()

dbutils.notebook.exit(
    f"validation_passed source={SOURCE_PATH} contract={contract['name']}@{contract['version']}"
)
