# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Publish a gold data product
# MAGIC
# MAGIC Builds one published gold mart **directly** in
# MAGIC `data_products_published.gas_market.<table_name>` from the silver
# MAGIC layer — no intermediate copy in the demo catalog — and applies the
# MAGIC `system.Certified` system tag (plus contract-tracking tags) so the
# MAGIC table shows the Certified badge in Catalog Explorer.
# MAGIC
# MAGIC The contract enforcement runs in the **next task**
# MAGIC (`06_validate_published`) per CLAUDE.md — validation is a separate
# MAGIC job task and fails the job if the contract is violated.

# COMMAND ----------

# MAGIC %pip install --quiet --index-url https://pypi-proxy.dev.databricks.com/simple pyyaml
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
dbutils.widgets.text("catalog_published", "data_products_published")
dbutils.widgets.text("table_name", "daily_portfolio_position")

CATALOG_DEMO = dbutils.widgets.get("catalog_demo")
CATALOG_PUBLISHED = dbutils.widgets.get("catalog_published")
TABLE = dbutils.widgets.get("table_name")

TARGET_FQN = f"{CATALOG_PUBLISHED}.gas_market.{TABLE}"
CONTRACT_PATH = (
    f"/Volumes/{CATALOG_PUBLISHED}/gas_market/contracts/published_{TABLE}.odcs.yaml"
)

print(f"Building {TARGET_FQN}")
print(f"Contract: {CONTRACT_PATH}")

# COMMAND ----------

# MAGIC %run ../lib/gold_marts

# COMMAND ----------

# MAGIC %run ../lib/odcs_lib

# COMMAND ----------

if TABLE not in PUBLISHED_MARTS:
    raise ValueError(
        f"Unknown published table '{TABLE}'. Known: {sorted(PUBLISHED_MARTS)}"
    )

df = PUBLISHED_MARTS[TABLE](spark, CATALOG_DEMO)

(
    df.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_FQN)
)
print(f"Wrote rows = {spark.table(TARGET_FQN).count():,}")

# COMMAND ----------
# MAGIC %md ## Tag as a Certified data product
# MAGIC
# MAGIC Two layers of tagging:
# MAGIC 1. **`system.certification_status = certified`** — the Unity Catalog
# MAGIC    **system-governed tag** that drives the green "Certified" badge in
# MAGIC    Catalog Explorer. Set with `SET TAG ON TABLE ... \`system.certification_status\` = \`certified\``
# MAGIC    (backticks required — this is the built-in Catalog Asset
# MAGIC    Certification feature, not a custom tag).
# MAGIC 2. **`data_product_*` snake_case tags** — application-level
# MAGIC    governance metadata (contract path, version, domain) discoverable
# MAGIC    via `information_schema.table_tags`.

# COMMAND ----------

contract = load_contract(CONTRACT_PATH)

description = contract.get("description", {}).get("purpose", "")
if description:
    spark.sql(
        f"COMMENT ON TABLE {TARGET_FQN} IS '{description.replace(chr(39), chr(39)*2)}'"
    )

# UC built-in certification badge (Catalog Explorer Certified UI).
# `SET TAG` isn't upsert, so unset first to keep the publish idempotent.
for tag_key in ("`system.certification_status`", "`certified`"):
    try:
        spark.sql(f"UNSET TAG ON TABLE {TARGET_FQN} {tag_key}")
    except Exception:
        pass
spark.sql(
    f"SET TAG ON TABLE {TARGET_FQN} "
    f"`system.certification_status` = `certified`"
)

# Application-level governance metadata
spark.sql(
    f"ALTER TABLE {TARGET_FQN} SET TAGS ("
    f"  'data_product_name' = '{contract['name']}',"
    f"  'data_product_version' = '{contract['version']}',"
    f"  'data_product_domain' = '{contract.get('domain', 'gas-market')}',"
    f"  'data_product_status' = 'published',"
    f"  'data_product_contract' = '{CONTRACT_PATH}'"
    f")"
)

display(
    spark.sql(
        f"SELECT tag_name, tag_value FROM {CATALOG_PUBLISHED}.information_schema.table_tags "
        f"WHERE schema_name='gas_market' AND table_name='{TABLE}' ORDER BY tag_name"
    )
)

# COMMAND ----------

dbutils.notebook.exit(f"published table={TARGET_FQN} certified=true")
