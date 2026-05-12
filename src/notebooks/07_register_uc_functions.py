# Databricks notebook source
# MAGIC %md
# MAGIC # 07 — Register governance UC functions
# MAGIC
# MAGIC Registers a SQL-callable surface over ODCS contracts in
# MAGIC `data_products_demo.governance`:
# MAGIC
# MAGIC | Object | Type | Purpose |
# MAGIC | --- | --- | --- |
# MAGIC | `contract_summary(yaml_text)` | Python UDF | One-line `name@version, N cols, M rules` summary |
# MAGIC | `contract_columns(yaml_text)` | Python UDF | Declared columns as `ARRAY<STRUCT<...>>` |
# MAGIC | `contract_quality_rules(yaml_text)` | Python UDF | Quality rules as `ARRAY<STRUCT<rule, target_column, params>>` |
# MAGIC | `validate_published_table(table_fqn, contract_path)` | SQL Procedure | Validates a UC table against an ODCS contract; raises on failure |
# MAGIC
# MAGIC > Why parsers take YAML *content* (not a path)? UC Python UDFs run in
# MAGIC > a sandbox that doesn't expose `/Volumes/...` as a regular
# MAGIC > filesystem, and `read_files(...)` requires a constant path so it
# MAGIC > can't be wrapped in a SQL UDF either. Pattern for ad-hoc SQL use:
# MAGIC >
# MAGIC > ```sql
# MAGIC > WITH yaml_text AS (
# MAGIC >   SELECT array_join(collect_list(value), char(10)) AS y
# MAGIC >   FROM read_files('/Volumes/.../foo.odcs.yaml', format => 'text')
# MAGIC > )
# MAGIC > SELECT data_products_demo.governance.contract_summary(y) FROM yaml_text;
# MAGIC > ```
# MAGIC >
# MAGIC > The `validate_published_table` procedure loads the YAML internally
# MAGIC > via `EXECUTE IMMEDIATE`, so callers just pass the contract path.

# COMMAND ----------

dbutils.widgets.text("catalog_demo", "data_products_demo")
CATALOG_DEMO = dbutils.widgets.get("catalog_demo")

GOV = f"{CATALOG_DEMO}.governance"

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {GOV} "
    f"COMMENT 'SQL-callable governance helpers for ODCS contracts'"
)
# Procedures must be created with the target catalog active.
spark.sql(f"USE CATALOG {CATALOG_DEMO}")
spark.sql("USE SCHEMA governance")

# CREATE OR REPLACE cannot change a function's language (Python <-> SQL),
# so explicitly drop any existing definitions to make the notebook
# safely re-runnable across language changes.
def _safe_drop(stmt: str) -> None:
    try:
        spark.sql(stmt)
    except Exception as e:
        print(f"  skipped: {stmt} -> {type(e).__name__}: {str(e)[:120]}")


for fn in (
    "read_contract_yaml",
    "contract_summary",
    "contract_columns",
    "contract_quality_rules",
    "validate_published_table",
):
    _safe_drop(f"DROP FUNCTION IF EXISTS {GOV}.{fn}")
    _safe_drop(f"DROP PROCEDURE IF EXISTS {GOV}.{fn}")

print(f"Schema ready: {GOV}")

# COMMAND ----------
# MAGIC %md ## 1. Parsers (UC Python UDFs operating on YAML content)

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE FUNCTION {GOV}.contract_summary(contract_yaml STRING)
RETURNS STRING
LANGUAGE PYTHON
COMMENT 'One-line ODCS contract summary: name@version [status] (N cols, M rules): col1, col2, ...'
AS $$
    import yaml
    c = yaml.safe_load(contract_yaml) or {{}}
    schema = (c.get('schema') or [{{}}])[0]
    cols = schema.get('properties') or []
    rules = c.get('quality') or []
    col_names = ', '.join(p.get('name', '') for p in cols)
    return (
        f"{{c.get('name', 'unnamed')}}@{{c.get('version', '0.0.0')}} "
        f"[{{c.get('status', 'unknown')}}] "
        f"({{len(cols)}} cols, {{len(rules)}} rules): {{col_names}}"
    )
$$
"""
)
print(f"Registered {GOV}.contract_summary")

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE FUNCTION {GOV}.contract_columns(contract_yaml STRING)
RETURNS ARRAY<STRUCT<column_name STRING, logical_type STRING, physical_type STRING, required BOOLEAN, description STRING>>
LANGUAGE PYTHON
COMMENT 'Declared column schema from an ODCS contract, as a queryable array.'
AS $$
    import yaml
    c = yaml.safe_load(contract_yaml) or {{}}
    schema = (c.get('schema') or [{{}}])[0]
    out = []
    for p in schema.get('properties') or []:
        out.append({{
            'column_name': p.get('name'),
            'logical_type': p.get('logicalType'),
            'physical_type': p.get('physicalType'),
            'required': bool(p.get('required', False)),
            'description': p.get('description'),
        }})
    return out
$$
"""
)
print(f"Registered {GOV}.contract_columns")

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE FUNCTION {GOV}.contract_quality_rules(contract_yaml STRING)
RETURNS ARRAY<STRUCT<rule STRING, target_column STRING, params STRING>>
LANGUAGE PYTHON
COMMENT 'Quality rules from an ODCS contract; params is the remaining rule fields as JSON.'
AS $$
    import json
    import yaml
    c = yaml.safe_load(contract_yaml) or {{}}
    out = []
    for r in c.get('quality') or []:
        rule = r.get('rule')
        col = r.get('column')
        params = {{k: v for k, v in r.items() if k not in ('rule', 'column', 'description')}}
        out.append({{
            'rule': rule,
            'target_column': col,
            'params': json.dumps(params, default=str),
        }})
    return out
$$
"""
)
print(f"Registered {GOV}.contract_quality_rules")

# COMMAND ----------
# MAGIC %md ## 2. Validation procedure (SQL Scripting)
# MAGIC
# MAGIC Loads the YAML via `EXECUTE IMMEDIATE` on `read_files()` (path
# MAGIC concatenated into the dynamic SQL so it's a constant at compile
# MAGIC time), parses rules via `contract_quality_rules`, then loops with
# MAGIC `EXECUTE IMMEDIATE` to check each rule against the live table.
# MAGIC Raises on any failure. Requires DBR 17.0+ / a recent DBSQL warehouse.

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE PROCEDURE {GOV}.validate_published_table(
  table_fqn STRING,
  contract_path STRING
)
LANGUAGE SQL
SQL SECURITY INVOKER
COMMENT 'Validate a UC table against an ODCS contract. Raises on violation.'
AS BEGIN
  DECLARE bad_count BIGINT DEFAULT 0;
  DECLARE total_count BIGINT DEFAULT 0;
  DECLARE distinct_count BIGINT DEFAULT 0;
  DECLARE threshold STRING;
  DECLARE in_set STRING;
  DECLARE sql_text STRING;
  DECLARE contract_yaml STRING;
  DECLARE error_count INT DEFAULT 0;
  DECLARE error_msgs STRING DEFAULT '';

  SET sql_text = format_string(
    "SELECT array_join(collect_list(value), char(10)) FROM read_files('%s', format => 'text')",
    contract_path);
  EXECUTE IMMEDIATE sql_text INTO contract_yaml;

  FOR rule_iter AS
    SELECT inline({GOV}.contract_quality_rules(contract_yaml))
  DO
    IF rule_iter.rule = 'rowCount' THEN
      SET threshold = COALESCE(get_json_object(rule_iter.params, '$.mustBeGreaterThan'), '0');
      SET sql_text = format_string("SELECT count(*) FROM %s", table_fqn);
      EXECUTE IMMEDIATE sql_text INTO total_count;
      IF total_count <= CAST(threshold AS BIGINT) THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [rowCount] count=' || total_count || ' not > ' || threshold;
      END IF;
    ELSEIF rule_iter.rule = 'nullCheck' THEN
      SET sql_text = format_string("SELECT count(*) FROM %s WHERE `%s` IS NULL", table_fqn, rule_iter.target_column);
      EXECUTE IMMEDIATE sql_text INTO bad_count;
      IF bad_count > 0 THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [nullCheck] ' || rule_iter.target_column || ' has ' || bad_count || ' nulls';
      END IF;
    ELSEIF rule_iter.rule = 'uniqueCheck' THEN
      SET sql_text = format_string("SELECT count(*), count(DISTINCT `%s`) FROM %s", rule_iter.target_column, table_fqn);
      EXECUTE IMMEDIATE sql_text INTO total_count, distinct_count;
      IF distinct_count <> total_count THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [uniqueCheck] ' || rule_iter.target_column || ' has ' || (total_count - distinct_count) || ' duplicates';
      END IF;
    ELSEIF rule_iter.rule = 'valueInSet' THEN
      SET in_set = get_json_object(rule_iter.params, '$.mustBeIn');
      SET sql_text = format_string(
        "SELECT count(*) FROM %s WHERE NOT array_contains(from_json('%s', 'array<string>'), CAST(`%s` AS STRING))",
        table_fqn, in_set, rule_iter.target_column);
      EXECUTE IMMEDIATE sql_text INTO bad_count;
      IF bad_count > 0 THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [valueInSet] ' || rule_iter.target_column || ' has ' || bad_count || ' rows outside ' || in_set;
      END IF;
    ELSEIF rule_iter.rule = 'minValue' THEN
      SET threshold = get_json_object(rule_iter.params, '$.mustBeGreaterThanOrEqualTo');
      SET sql_text = format_string("SELECT count(*) FROM %s WHERE `%s` < %s", table_fqn, rule_iter.target_column, threshold);
      EXECUTE IMMEDIATE sql_text INTO bad_count;
      IF bad_count > 0 THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [minValue] ' || rule_iter.target_column || ' has ' || bad_count || ' values < ' || threshold;
      END IF;
    ELSEIF rule_iter.rule = 'maxValue' THEN
      SET threshold = get_json_object(rule_iter.params, '$.mustBeLessThanOrEqualTo');
      SET sql_text = format_string("SELECT count(*) FROM %s WHERE `%s` > %s", table_fqn, rule_iter.target_column, threshold);
      EXECUTE IMMEDIATE sql_text INTO bad_count;
      IF bad_count > 0 THEN
        SET error_count = error_count + 1;
        SET error_msgs = error_msgs || ' | [maxValue] ' || rule_iter.target_column || ' has ' || bad_count || ' values > ' || threshold;
      END IF;
    END IF;
  END FOR;

  IF error_count > 0 THEN
    SELECT raise_error('Contract validation FAILED for ' || table_fqn || ': ' || error_msgs);
  END IF;
END
"""
)
print(f"Registered {GOV}.validate_published_table")

# COMMAND ----------

display(spark.sql(f"SHOW USER FUNCTIONS IN {GOV}"))

# COMMAND ----------

dbutils.notebook.exit(f"governance_registered schema={GOV}")
