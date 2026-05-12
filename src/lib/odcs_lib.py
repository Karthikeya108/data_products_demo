# Databricks notebook source
# MAGIC %md
# MAGIC # ODCS contract library
# MAGIC
# MAGIC Reusable helpers for the Open Data Contract Standard (ODCS) v3.0.2.
# MAGIC
# MAGIC Two primary functions per the demo brief:
# MAGIC - `odcs_contract_generator(table_fqn, ...)` -> ODCS contract dict
# MAGIC - `contract_validator(source, contract)` -> `ValidationResult`
# MAGIC
# MAGIC Plus IO helpers: `load_contract`, `save_contract`.
# MAGIC
# MAGIC `source` accepts either a UC table FQN (`catalog.schema.table`) or a
# MAGIC `/Volumes/...` CSV path so the same validator covers source CSVs and
# MAGIC published tables.

# COMMAND ----------

import json
import os
import uuid
from dataclasses import dataclass, field
from typing import Any

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    TimestampType,
)

ODCS_API_VERSION = "v3.0.2"


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


# COMMAND ----------
# MAGIC %md ## Generator

# COMMAND ----------

_NUMERIC_TYPES = (IntegerType, LongType, ShortType, DoubleType, FloatType, DecimalType)


def _spark_to_logical(dtype) -> tuple[str, str]:
    physical = dtype.simpleString()
    if isinstance(dtype, (IntegerType, LongType, ShortType)):
        return "integer", physical
    if isinstance(dtype, (DoubleType, FloatType, DecimalType)):
        return "number", physical
    if isinstance(dtype, BooleanType):
        return "boolean", physical
    if isinstance(dtype, (DateType, TimestampType)):
        return "date", physical
    if isinstance(dtype, StringType):
        return "string", physical
    return "object", physical


def odcs_contract_generator(
    table_fqn: str,
    *,
    version: str = "1.0.0",
    domain: str | None = None,
    data_product: str | None = None,
    owner: str | None = None,
    description: dict | None = None,
    quality_overrides: list[dict] | None = None,
) -> dict:
    """Introspect a UC table/view and return an ODCS v3 contract dict.

    The dict can be dumped with `yaml.safe_dump` and saved to a Volume.
    """
    spark = _spark()
    catalog, schema, table = table_fqn.split(".")
    df = spark.read.table(table_fqn)

    properties: list[dict] = []
    for fld in df.schema.fields:
        logical, physical = _spark_to_logical(fld.dataType)
        prop = {
            "name": fld.name,
            "logicalType": logical,
            "physicalType": physical,
            "required": not fld.nullable,
        }
        if fld.metadata.get("comment"):
            prop["description"] = fld.metadata["comment"]
        properties.append(prop)

    quality: list[dict] = quality_overrides or []
    if not quality_overrides:
        quality.append(
            {
                "rule": "rowCount",
                "description": "Table must contain at least one row",
                "mustBeGreaterThan": 0,
            }
        )
        # Heuristic: enforce non-null on first NOT NULL column (likely a key)
        for prop in properties:
            if prop["required"]:
                quality.append(
                    {
                        "rule": "nullCheck",
                        "column": prop["name"],
                        "mustBe": 0,
                        "description": f"Column {prop['name']} must have zero nulls",
                    }
                )
                break

    return {
        "apiVersion": ODCS_API_VERSION,
        "kind": "DataContract",
        "id": str(uuid.uuid5(uuid.NAMESPACE_DNS, table_fqn)),
        "name": table,
        "version": version,
        "status": "active",
        "domain": domain or "gas-market",
        "dataProduct": data_product or table,
        "tenant": "gas-market-demo",
        "description": description
        or {
            "purpose": f"Data contract for {table_fqn}",
            "usage": "Programmatic consumption by downstream data products",
            "limitations": "Synthetic demo data; not for production use",
        },
        "servers": [
            {
                "server": "databricks",
                "type": "databricks",
                "catalog": catalog,
                "schema": schema,
                "format": "delta",
            }
        ],
        "schema": [
            {
                "name": table,
                "logicalType": "object",
                "physicalName": f"{catalog}.{schema}.{table}",
                "properties": properties,
            }
        ],
        "quality": quality,
        "team": [{"username": owner or "data-products-team", "role": "owner"}],
        "support": [{"channel": "data-products", "tool": "slack"}],
        "tags": ["energy", "gas-market-demo", domain or "gas-market"],
    }


# COMMAND ----------
# MAGIC %md ## Validator

# COMMAND ----------


@dataclass
class ValidationIssue:
    severity: str
    rule: str
    message: str
    details: dict | None = None


@dataclass
class ValidationResult:
    target: str
    contract_name: str
    contract_version: str
    issues: list[ValidationIssue] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not any(i.severity == "error" for i in self.issues)

    @property
    def error_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "error")

    @property
    def warn_count(self) -> int:
        return sum(1 for i in self.issues if i.severity == "warn")

    def to_dict(self) -> dict:
        return {
            "target": self.target,
            "contract": f"{self.contract_name}@{self.contract_version}",
            "passed": self.passed,
            "errors": self.error_count,
            "warnings": self.warn_count,
            "issues": [
                {
                    "severity": i.severity,
                    "rule": i.rule,
                    "message": i.message,
                    "details": i.details,
                }
                for i in self.issues
            ],
        }

    def summary(self) -> str:
        status = "PASSED" if self.passed else "FAILED"
        return (
            f"[{status}] {self.target} vs {self.contract_name}@{self.contract_version} "
            f"| errors={self.error_count} warnings={self.warn_count}"
        )

    def raise_if_failed(self) -> None:
        if not self.passed:
            errs = "\n".join(
                f"  - [{i.rule}] {i.message}"
                for i in self.issues
                if i.severity == "error"
            )
            raise ContractValidationError(
                f"Contract '{self.contract_name}@{self.contract_version}' "
                f"violated by {self.target}:\n{errs}"
            )


class ContractValidationError(Exception):
    pass


def _load_source(source) -> tuple[DataFrame, str]:
    spark = _spark()
    if isinstance(source, DataFrame):
        return source, "<DataFrame>"
    if not isinstance(source, str):
        raise TypeError(f"source must be a string FQN, Volume path, or DataFrame; got {type(source)}")
    if source.startswith("/Volumes/") or source.startswith("dbfs:/"):
        df = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(source)
        )
        return df, source
    return spark.read.table(source), source


def _types_compatible(expected: str, actual: str) -> bool:
    if expected == actual:
        return True
    numeric = {"int", "bigint", "smallint", "tinyint", "double", "float"}
    if expected.startswith("decimal") and actual.startswith("decimal"):
        return True
    if expected.split("(")[0] in numeric and actual.split("(")[0] in numeric:
        return True
    # Allow Auto Loader / CSV inference to widen ints to longs etc.
    return False


def contract_validator(source, contract: dict | str) -> ValidationResult:
    """Validate a UC table/view or Volume CSV path against an ODCS contract.

    Args:
        source: table FQN, `/Volumes/...` CSV path, or DataFrame
        contract: contract dict or path to a YAML file (local or Volume)
    """
    spark = _spark()
    if isinstance(contract, str):
        contract = load_contract(contract)

    df, identifier = _load_source(source)
    schema_def = contract["schema"][0]
    expected_props = {p["name"]: p for p in schema_def["properties"]}
    actual_fields = {f.name: f for f in df.schema.fields}

    result = ValidationResult(
        target=identifier,
        contract_name=contract.get("name", "unnamed"),
        contract_version=contract.get("version", "0.0.0"),
    )

    for col_name, prop in expected_props.items():
        if col_name not in actual_fields:
            result.issues.append(
                ValidationIssue(
                    "error",
                    "schema.missingColumn",
                    f"Required column '{col_name}' missing from {identifier}",
                )
            )
            continue
        expected_physical = prop.get("physicalType")
        actual_physical = actual_fields[col_name].dataType.simpleString()
        if expected_physical and not _types_compatible(expected_physical, actual_physical):
            result.issues.append(
                ValidationIssue(
                    "error",
                    "schema.typeMismatch",
                    f"Column '{col_name}' expected {expected_physical}, got {actual_physical}",
                    {"expected": expected_physical, "actual": actual_physical},
                )
            )

    for col_name in actual_fields:
        if col_name not in expected_props:
            result.issues.append(
                ValidationIssue(
                    "warn",
                    "schema.unexpectedColumn",
                    f"Column '{col_name}' present in data but not declared in contract",
                )
            )

    row_count_cache = None
    for rule in contract.get("quality", []):
        rule_name = rule.get("rule")

        if rule_name == "rowCount":
            row_count_cache = row_count_cache if row_count_cache is not None else df.count()
            threshold = rule.get("mustBeGreaterThan", 0)
            if not row_count_cache > threshold:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.rowCount",
                        f"Row count {row_count_cache} is not > {threshold}",
                        {"actual": row_count_cache, "threshold": threshold},
                    )
                )

        elif rule_name == "nullCheck":
            col = rule["column"]
            if col not in actual_fields:
                continue
            nulls = df.filter(F.col(col).isNull()).count()
            allowed = rule.get("mustBe", 0)
            if nulls > allowed:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.nullCheck",
                        f"Column '{col}' has {nulls} nulls; allowed <= {allowed}",
                        {"column": col, "actual": nulls, "allowed": allowed},
                    )
                )

        elif rule_name == "uniqueCheck":
            col = rule["column"]
            if col not in actual_fields:
                continue
            row_count_cache = row_count_cache if row_count_cache is not None else df.count()
            distinct = df.select(col).distinct().count()
            if distinct != row_count_cache:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.uniqueCheck",
                        f"Column '{col}' has {row_count_cache - distinct} duplicate values",
                        {"column": col, "duplicates": row_count_cache - distinct},
                    )
                )

        elif rule_name == "valueInSet":
            col = rule["column"]
            if col not in actual_fields:
                continue
            allowed = rule["mustBeIn"]
            bad = df.filter(~F.col(col).isin(allowed)).count()
            if bad > 0:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.valueInSet",
                        f"Column '{col}' has {bad} rows with values outside {allowed}",
                        {"column": col, "bad_rows": bad, "allowed": allowed},
                    )
                )

        elif rule_name == "minValue":
            col = rule["column"]
            if col not in actual_fields:
                continue
            threshold = rule["mustBeGreaterThanOrEqualTo"]
            bad = df.filter(F.col(col) < F.lit(threshold)).count()
            if bad > 0:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.minValue",
                        f"Column '{col}' has {bad} rows with values < {threshold}",
                        {"column": col, "bad_rows": bad, "threshold": threshold},
                    )
                )

        elif rule_name == "maxValue":
            col = rule["column"]
            if col not in actual_fields:
                continue
            threshold = rule["mustBeLessThanOrEqualTo"]
            bad = df.filter(F.col(col) > F.lit(threshold)).count()
            if bad > 0:
                result.issues.append(
                    ValidationIssue(
                        "error",
                        "quality.maxValue",
                        f"Column '{col}' has {bad} rows with values > {threshold}",
                        {"column": col, "bad_rows": bad, "threshold": threshold},
                    )
                )

    return result


# COMMAND ----------
# MAGIC %md ## Contract IO

# COMMAND ----------


def load_contract(path: str) -> dict:
    """Load an ODCS contract from a local path or `/Volumes/...` path."""
    with open(path, "r") as fh:
        return yaml.safe_load(fh)


def save_contract(contract: dict, path: str) -> None:
    """Persist an ODCS contract as YAML. Creates parent dirs if needed."""
    parent = os.path.dirname(path)
    if parent and not parent.startswith("/Volumes/"):
        os.makedirs(parent, exist_ok=True)
    with open(path, "w") as fh:
        yaml.safe_dump(contract, fh, sort_keys=False, default_flow_style=False)


def contract_summary(contract: dict) -> str:
    cols = ", ".join(p["name"] for p in contract["schema"][0]["properties"])
    return (
        f"{contract['name']}@{contract['version']} "
        f"[{contract['status']}] "
        f"({len(contract['schema'][0]['properties'])} cols, "
        f"{len(contract.get('quality', []))} rules): {cols}"
    )
