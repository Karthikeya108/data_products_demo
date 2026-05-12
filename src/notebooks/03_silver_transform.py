# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Silver transform
# MAGIC
# MAGIC Clean, type, and enrich the bronze tables. Silver is the integration
# MAGIC layer feeding all downstream gold marts.

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
CATALOG = dbutils.widgets.get("catalog_demo")

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------
# MAGIC %md ## silver.gas_trades

# COMMAND ----------

bronze_trades = spark.table(f"{CATALOG}.bronze.gas_trades")

silver_trades = (
    bronze_trades.withColumn("counterparty", F.upper(F.col("counterparty")))
    .withColumn("buy_sell", F.upper(F.col("buy_sell")))
    .withColumn(
        "direction_sign", F.when(F.col("buy_sell") == "BUY", 1).otherwise(-1)
    )
    .withColumn(
        "notional_eur",
        F.round(F.col("volume_mwh") * F.col("price_eur_mwh"), 2),
    )
    .filter(F.col("volume_mwh") > 0)
    .filter(F.col("price_eur_mwh") >= 0)
)

(
    silver_trades.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.gas_trades")
)
print(f"silver.gas_trades rows = {spark.table(f'{CATALOG}.silver.gas_trades').count():,}")

# COMMAND ----------
# MAGIC %md ## silver.storage_inventory

# COMMAND ----------

bronze_storage = spark.table(f"{CATALOG}.bronze.storage_inventory")

silver_storage = (
    bronze_storage.withColumn(
        "fill_pct",
        F.round(F.col("working_gas_mwh") / F.col("capacity_mwh"), 6),
    )
    .withColumn(
        "net_flow_mwh", F.col("injection_mwh") - F.col("withdrawal_mwh")
    )
    .filter(F.col("capacity_mwh") > 0)
)

(
    silver_storage.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.storage_inventory")
)
print(
    f"silver.storage_inventory rows = "
    f"{spark.table(f'{CATALOG}.silver.storage_inventory').count():,}"
)

# COMMAND ----------

dbutils.notebook.exit("silver_complete")
