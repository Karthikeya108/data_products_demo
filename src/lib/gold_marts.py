# Databricks notebook source
# MAGIC %md
# MAGIC # Gold mart builders
# MAGIC
# MAGIC One function per gold table. The published-mart functions in
# MAGIC `PUBLISHED_MARTS` are written **directly** into
# MAGIC `data_products_published.gas_market.*` by `05_publish_table.py` —
# MAGIC there is no intermediate copy in the demo catalog.

# COMMAND ----------

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _trades(spark: SparkSession, catalog_demo: str) -> DataFrame:
    return spark.table(f"{catalog_demo}.silver.gas_trades")


def _storage(spark: SparkSession, catalog_demo: str) -> DataFrame:
    return spark.table(f"{catalog_demo}.silver.storage_inventory")


# COMMAND ----------
# MAGIC %md ## Published marts

# COMMAND ----------


def build_daily_portfolio_position(spark: SparkSession, catalog_demo: str) -> DataFrame:
    return (
        _trades(spark, catalog_demo)
        .groupBy("trade_date", "hub", "country", "counterparty")
        .agg(
            F.sum(F.when(F.col("buy_sell") == "BUY", F.col("volume_mwh")).otherwise(0))
            .cast("bigint")
            .alias("gross_buy_mwh"),
            F.sum(F.when(F.col("buy_sell") == "SELL", F.col("volume_mwh")).otherwise(0))
            .cast("bigint")
            .alias("gross_sell_mwh"),
            F.sum(F.col("direction_sign") * F.col("volume_mwh"))
            .cast("bigint")
            .alias("net_position_mwh"),
            F.sum(F.col("notional_eur")).cast("double").alias("gross_notional_eur"),
            F.count("*").cast("bigint").alias("trade_count"),
        )
    )


def build_storage_utilization(spark: SparkSession, catalog_demo: str) -> DataFrame:
    return (
        _storage(spark, catalog_demo)
        .groupBy("snapshot_date", "country")
        .agg(
            F.countDistinct("facility_id").cast("bigint").alias("facility_count"),
            F.sum("capacity_mwh").cast("bigint").alias("total_capacity_mwh"),
            F.sum("working_gas_mwh").cast("bigint").alias("total_working_gas_mwh"),
            F.sum("injection_mwh").cast("bigint").alias("total_injection_mwh"),
            F.sum("withdrawal_mwh").cast("bigint").alias("total_withdrawal_mwh"),
            F.round(F.avg("fill_pct"), 6).cast("double").alias("avg_fill_pct"),
        )
    )


def build_counterparty_exposure(spark: SparkSession, catalog_demo: str) -> DataFrame:
    return (
        _trades(spark, catalog_demo)
        .groupBy("trade_date", "counterparty")
        .agg(
            F.sum(F.when(F.col("buy_sell") == "BUY", F.col("volume_mwh")).otherwise(0))
            .cast("bigint")
            .alias("gross_long_mwh"),
            F.sum(F.when(F.col("buy_sell") == "SELL", F.col("volume_mwh")).otherwise(0))
            .cast("bigint")
            .alias("gross_short_mwh"),
            F.sum(F.col("direction_sign") * F.col("volume_mwh"))
            .cast("bigint")
            .alias("net_position_mwh"),
            F.sum(F.col("notional_eur")).cast("double").alias("gross_notional_eur"),
            F.count("*").cast("bigint").alias("trade_count"),
        )
    )


PUBLISHED_MARTS = {
    "daily_portfolio_position": build_daily_portfolio_position,
    "storage_utilization": build_storage_utilization,
    "counterparty_exposure": build_counterparty_exposure,
}


# COMMAND ----------
# MAGIC %md ## Internal (non-published) marts
# MAGIC These stay in `data_products_demo.gold` and are never promoted to the published catalog.

# COMMAND ----------


def build_internal_trader_pnl(spark: SparkSession, catalog_demo: str) -> DataFrame:
    trades = _trades(spark, catalog_demo)
    return (
        trades.withColumn("mid_price", F.lit(32.5))
        .withColumn(
            "trade_pnl_eur",
            F.col("direction_sign")
            * (F.col("mid_price") - F.col("price_eur_mwh"))
            * F.col("volume_mwh"),
        )
        .groupBy("trade_date", "trader_id", "desk")
        .agg(
            F.round(F.sum("trade_pnl_eur"), 2).cast("double").alias("pnl_eur"),
            F.count("*").cast("bigint").alias("trade_count"),
        )
    )


INTERNAL_MARTS = {
    "internal_trader_pnl": build_internal_trader_pnl,
}
