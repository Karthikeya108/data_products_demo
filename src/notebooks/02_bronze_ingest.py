# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Bronze ingest
# MAGIC
# MAGIC Reads the validated source CSVs from the landing volume and writes
# MAGIC bronze Delta tables with explicit typing + ingestion metadata.

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
CATALOG = dbutils.widgets.get("catalog_demo")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

LANDING = f"/Volumes/{CATALOG}/landing/files"

# COMMAND ----------
# MAGIC %md ## gas_trades -> bronze

# COMMAND ----------

trades_schema = StructType(
    [
        StructField("trade_id", StringType(), False),
        StructField("trade_date", DateType(), False),
        StructField("settlement_date", DateType(), False),
        StructField("counterparty", StringType(), False),
        StructField("hub", StringType(), False),
        StructField("country", StringType(), False),
        StructField("buy_sell", StringType(), False),
        StructField("volume_mwh", IntegerType(), False),
        StructField("price_eur_mwh", DoubleType(), False),
        StructField("trader_id", StringType(), False),
        StructField("desk", StringType(), False),
    ]
)

trades_bronze = (
    spark.read.option("header", True)
    .schema(trades_schema)
    .csv(f"{LANDING}/gas_trades/")
    .selectExpr("*", "_metadata.file_path as _source_file")
    .withColumn("_ingestion_ts", F.current_timestamp())
)

(
    trades_bronze.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.bronze.gas_trades")
)
print(f"bronze.gas_trades rows = {spark.table(f'{CATALOG}.bronze.gas_trades').count():,}")

# COMMAND ----------
# MAGIC %md ## storage_inventory -> bronze

# COMMAND ----------

storage_schema = StructType(
    [
        StructField("snapshot_date", DateType(), False),
        StructField("facility_id", StringType(), False),
        StructField("facility_name", StringType(), False),
        StructField("country", StringType(), False),
        StructField("capacity_mwh", IntegerType(), False),
        StructField("working_gas_mwh", IntegerType(), False),
        StructField("injection_mwh", IntegerType(), False),
        StructField("withdrawal_mwh", IntegerType(), False),
    ]
)

storage_bronze = (
    spark.read.option("header", True)
    .schema(storage_schema)
    .csv(f"{LANDING}/storage_inventory/")
    .selectExpr("*", "_metadata.file_path as _source_file")
    .withColumn("_ingestion_ts", F.current_timestamp())
)

(
    storage_bronze.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.bronze.storage_inventory")
)
print(
    f"bronze.storage_inventory rows = "
    f"{spark.table(f'{CATALOG}.bronze.storage_inventory').count():,}"
)

# COMMAND ----------

dbutils.notebook.exit("bronze_complete")
