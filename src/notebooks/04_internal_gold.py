# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Internal (non-published) gold
# MAGIC
# MAGIC Builds gold tables that stay inside `data_products_demo.gold` and are
# MAGIC never promoted to the published catalog. Published gold tables are
# MAGIC built **directly** in `data_products_published.gas_market` by
# MAGIC `05_publish_table.py` — there is no duplicate copy in the demo
# MAGIC catalog.

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
CATALOG = dbutils.widgets.get("catalog_demo")

# COMMAND ----------

# MAGIC %run ../lib/gold_marts

# COMMAND ----------

for name, builder in INTERNAL_MARTS.items():
    df = builder(spark, CATALOG)
    target = f"{CATALOG}.gold.{name}"
    (
        df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target)
    )
    print(f"Built {target} rows={spark.table(target).count():,} (NOT PUBLISHED)")

# COMMAND ----------

dbutils.notebook.exit("internal_gold_complete")
