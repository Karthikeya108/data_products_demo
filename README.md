# Gas Market Data Product — end-to-end demo on Databricks

A European gas trading + storage data product, built end-to-end
on Databricks with **ODCS (Open Data Contract Standard) v3.0.2** contracts
enforced at both the **source** boundary and the **publication** boundary.

The pipeline ingests synthetic trading and storage CSVs through a
medallion architecture, publishes a curated set of gold tables to a
**separate published catalog**, tags them as Certified data products,
and validates each one against its ODCS contract as a **separate job
task** so contract violations fail the run.

A complementary set of **Unity Catalog functions and a SQL stored
procedure** make contracts queryable and validatable from any DBSQL
warehouse — no Python lib needed for consumers.

---

## Table of contents
1. [Architecture](#architecture)
2. [Project layout](#project-layout)
3. [Catalogs, schemas, volumes](#catalogs-schemas-volumes)
4. [Published data products](#published-data-products)
5. [Contracts (ODCS)](#contracts-odcs)
6. [Reusable functions](#reusable-functions)
7. [The DAB job](#the-dab-job)
8. [Deploy & run](#deploy--run)
9. [Demo walkthrough](#demo-walkthrough)
10. [Extending: adding a new data product](#extending-adding-a-new-data-product)
11. [Limitations & notes](#limitations--notes)

---

## Architecture

```
   Trading platform CSV ─┐  (1) Source ODCS contract validated as a
                         │      SEPARATE job task before bronze
   Storage facility CSV ─┴──>  data_products_demo.landing.files
                                          │
                                          ▼
                            data_products_demo.bronze.*
                                          │
                                          ▼
                            data_products_demo.silver.*
                            │                  │
                            │ (internal only)  │ (published)
                            ▼                  ▼
          data_products_demo.gold      data_products_published.gas_market.*
          (internal_trader_pnl)        ── tagged certified=true (Certified badge)
                                       ── (3) validated against ODCS contract
                                           by a SEPARATE job task

   Contracts (ODCS v3.0.2):
     source_*    -> /Volumes/data_products_demo/landing/contracts/
     published_* -> /Volumes/data_products_published/gas_market/contracts/

   SQL-callable governance layer:
     data_products_demo.governance.contract_summary(yaml)         (Python UDF)
     data_products_demo.governance.contract_columns(yaml)         (Python UDF)
     data_products_demo.governance.contract_quality_rules(yaml)   (Python UDF)
     data_products_demo.governance.validate_published_table(...)  (SQL procedure)
```

Key principles:
- A gold table intended for publishing is **created directly** in
  `data_products_published.gas_market` — never duplicated in the demo
  catalog.
- Contract validation is a **separate task** in the job (per the CLAUDE.md
  brief), not a side-effect of the transform — a contract violation
  surfaces as a distinct red task, not a buried exception.
- Source CSVs **must** satisfy their source contract before bronze ingest.

---

## Project layout

```
dp_e2e/
├── README.md                                  ← this file
├── CLAUDE.md                                  ← original demo brief
├── databricks.yml                             ← DAB entrypoint
├── resources/
│   └── data_product_pipeline.job.yml          ← multi-task job DAG
├── contracts/                                 ← checked-in ODCS contracts
│   ├── source_gas_trades.odcs.yaml
│   ├── source_storage_inventory.odcs.yaml
│   ├── published_daily_portfolio_position.odcs.yaml
│   ├── published_storage_utilization.odcs.yaml
│   └── published_counterparty_exposure.odcs.yaml
└── src/
    ├── lib/
    │   ├── odcs_lib.py                        ← odcs_contract_generator, contract_validator
    │   ├── gold_marts.py                      ← per-table mart builder registry
    │   └── data_gen.py                        ← synthetic gas-market data generator
    └── notebooks/
        ├── 00_setup_and_generate.py           ← catalogs, schemas, volumes, data, contracts
        ├── 01_validate_source.py              ← parameterized source CSV validator
        ├── 02_bronze_ingest.py                ← CSV → bronze Delta
        ├── 03_silver_transform.py             ← bronze → silver (typed, enriched)
        ├── 04_internal_gold.py                ← non-published gold (stays in demo)
        ├── 05_publish_table.py                ← builds published mart + Certified tag
        ├── 06_validate_published.py           ← contract check on published table
        ├── 07_register_uc_functions.py        ← governance UDFs + SQL procedure
        └── 99_demo.py                         ← presenter walkthrough
```

---

## Catalogs, schemas, volumes

| Object | Purpose |
| --- | --- |
| `data_products_demo` | Workspace for medallion + governance. Not a publication target. |
| &nbsp;&nbsp;`.landing.files` (Volume) | Source CSVs dropped by upstream systems |
| &nbsp;&nbsp;`.landing.contracts` (Volume) | Source-system ODCS contracts validated before ingest |
| &nbsp;&nbsp;`.bronze.*` | Raw typed ingest with audit columns |
| &nbsp;&nbsp;`.silver.*` | Cleaned, joined, enriched |
| &nbsp;&nbsp;`.gold.*` | **Internal-only** marts (e.g. `internal_trader_pnl`) |
| &nbsp;&nbsp;`.governance.*` | SQL-callable UC functions + procedure |
| `data_products_published` | Publication catalog — only Certified data products live here |
| &nbsp;&nbsp;`.gas_market.*` | The three published tables |
| &nbsp;&nbsp;`.gas_market.contracts` (Volume) | Published-table ODCS contracts |

---

## Published data products

Three Certified data products in `data_products_published.gas_market`,
each paired with an ODCS contract and validated on every job run.

| Table | Purpose | Consumers | Contract |
| --- | --- | --- | --- |
| `daily_portfolio_position` | Net trading position by hub + counterparty | Risk, finance, trading reporting | `published_daily_portfolio_position.odcs.yaml` |
| `storage_utilization` | EU storage utilization by country | Market analysts, regulatory reporting | `published_storage_utilization.odcs.yaml` |
| `counterparty_exposure` | Daily exposure per counterparty | Credit risk, concentration limits | `published_counterparty_exposure.odcs.yaml` |

Each published table is tagged with the Unity Catalog **system-governed
certification tag** plus application-level governance metadata
(queryable from `information_schema.table_tags`):

```
system.certification_status = certified     ← drives the Catalog Explorer Certified badge
data_product_name           = <contract.name>
data_product_version        = <contract.version>
data_product_domain         = gas-market
data_product_status         = published
data_product_contract       = /Volumes/.../published_<name>.odcs.yaml
```

The `system.certification_status` tag is set via:
```sql
SET TAG ON TABLE catalog.schema.table `system.certification_status` = `certified`
```
(backticks around the key are required because of the `.`; the value is
restricted to `certified` or `deprecated` by the UC governed-tag system.)
That's the supported UC mechanism for the green Certified badge in
Catalog Explorer — *not* a custom user tag.

`gold.internal_trader_pnl` is deliberately *not* published — being in
gold does not automatically make a table a data product; publication is
a deliberate decision.

---

## Contracts (ODCS)

[ODCS v3.0.2](https://bitol-io.github.io/open-data-contract-standard/)
contracts declare what a producer guarantees: schema, types, quality
rules, support channel, SLA. Contracts in this repo cover both ends:

- **Source contracts** (`contracts/source_*.odcs.yaml`) describe the
  incoming CSV. The `01_validate_source` task fails the job if the
  landed CSV violates the contract — bad data never reaches bronze.
- **Published contracts** (`contracts/published_*.odcs.yaml`) describe
  the published gold table. The `06_validate_published` task fails the
  job if the table produced by the publish step violates the contract.

Supported quality rules in this demo:
`rowCount`, `nullCheck`, `uniqueCheck`, `valueInSet`, `minValue`, `maxValue`.

Example fragment from `published_daily_portfolio_position.odcs.yaml`:

```yaml
schema:
  - name: daily_portfolio_position
    properties:
      - { name: trade_date,         physicalType: date,    required: true }
      - { name: hub,                physicalType: string,  required: true }
      - { name: net_position_mwh,   physicalType: bigint,  required: true }
      ...
quality:
  - { rule: rowCount,    mustBeGreaterThan: 0 }
  - { rule: nullCheck,   column: trade_date, mustBe: 0 }
  - { rule: valueInSet,  column: hub, mustBeIn: [TTF, NBP, PSV, NCG, THE, CEGH, PEG] }
  - { rule: minValue,    column: trade_count, mustBeGreaterThanOrEqualTo: 1 }
```

---

## Reusable functions

### Python (Spark-side, used by job tasks)

In `src/lib/odcs_lib.py`. Both functions need a `SparkSession` — they
read tables and run aggregates — so they run from notebooks/jobs, not
from UC UDFs.

```python
# Generate an ODCS contract skeleton from any UC table
contract = odcs_contract_generator(
    "data_products_published.gas_market.counterparty_exposure",
    domain="gas-market",
    owner="data-products-team",
)

# Validate any UC table / Volume CSV / DataFrame against a contract
result = contract_validator(
    "data_products_published.gas_market.daily_portfolio_position",
    "/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml",
)
result.raise_if_failed()  # used by the job tasks
```

Helpers: `load_contract(path)`, `save_contract(contract, path)`,
`contract_summary(contract)`.

### Gold mart registry

In `src/lib/gold_marts.py`. Each builder takes the catalog name and
returns a DataFrame. Published mart builders are registered in
`PUBLISHED_MARTS`; internal in `INTERNAL_MARTS`.

```python
PUBLISHED_MARTS = {
    "daily_portfolio_position": build_daily_portfolio_position,
    "storage_utilization":      build_storage_utilization,
    "counterparty_exposure":    build_counterparty_exposure,
}
```

`05_publish_table.py` dispatches via this registry, parameterized by
`table_name`.

### SQL-callable governance (UC functions + procedure)

Registered in `data_products_demo.governance` by
`07_register_uc_functions.py`. Useful for ad-hoc SQL consumers who
don't have access to the Python lib.

| Function | Type | Input | Output |
| --- | --- | --- | --- |
| `contract_summary(yaml_text)` | Python UDF | YAML *content* | One-line summary string |
| `contract_columns(yaml_text)` | Python UDF | YAML *content* | `ARRAY<STRUCT<column_name, logical_type, physical_type, required, description>>` |
| `contract_quality_rules(yaml_text)` | Python UDF | YAML *content* | `ARRAY<STRUCT<rule, target_column, params>>` (params is JSON) |
| `validate_published_table(table_fqn, contract_path)` | SQL Procedure | Table FQN + Volume path to contract | Raises `USER_RAISED_EXCEPTION` on violation |

> The Python UDFs take YAML *content* (not a path) because UC Python
> UDFs run in a sandbox that can't access `/Volumes/`, and `read_files()`
> requires a constant path so it can't be wrapped in a SQL UDF. The
> stored procedure works around this by loading the YAML internally
> via `format_string` + `EXECUTE IMMEDIATE`, so callers just pass the
> path.

#### SQL usage

Browse a contract from SQL:

```sql
WITH yaml_text AS (
  SELECT array_join(collect_list(value), char(10)) AS y
  FROM read_files(
    '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml',
    format => 'text'
  )
)
SELECT data_products_demo.governance.contract_summary(y) AS summary FROM yaml_text;
```

Validate a published table:

```sql
CALL data_products_demo.governance.validate_published_table(
  'data_products_published.gas_market.daily_portfolio_position',
  '/Volumes/data_products_published/gas_market/contracts/published_daily_portfolio_position.odcs.yaml'
);
-- Success: no rows, no error.
-- Failure: USER_RAISED_EXCEPTION with the violated rule + count.
```

---

## The DAB job

13 tasks defined in `resources/data_product_pipeline.job.yml`, run on
serverless compute. Validation is always a **separate task** from the
transform that produced the data — so contract failures show up as a
red leaf in the DAG, not as a buried error in a transform task.

```
generate_source_data
 ├─► validate_source_gas_trades ──┐
 ├─► validate_source_storage_inventory ──┐
 └─► register_governance_functions       │
                                         ▼
                                      bronze_ingest
                                         │
                                         ▼
                                      silver_transform
                                         │
       ┌─────────────────────────────────┼───────────────────────────────────────┐
       ▼                                 ▼                                       ▼
  build_internal_gold       publish_daily_portfolio_position           publish_storage_utilization     publish_counterparty_exposure
                                         │                                       │                                │
                                         ▼                                       ▼                                ▼
                            validate_published_daily_portfolio_position   validate_published_storage_utilization   validate_published_counterparty_exposure
```

---

## Deploy & run

Prerequisites:
- `databricks` CLI v0.287+ on PATH
- Local `terraform` binary (any modern version) — the CLI's bundled
  Terraform's signing key is expired so we point at the local one
- An authenticated Databricks CLI profile pointing at the target
  workspace (OAuth is recommended). Set it up once:
  ```bash
  databricks auth login --host <your-workspace-host> --profile <profile-name>
  ```
- The target workspace must have these catalogs (or the user must be
  able to create them): `data_products_demo`, `data_products_published`.

```bash
# from the repo root — replace <profile> with your CLI profile name
export DATABRICKS_TF_EXEC_PATH=$(which terraform)
export DATABRICKS_TF_VERSION=$(terraform version | head -1 | awk '{print $2}' | tr -d v)

databricks bundle validate --target dev --profile <profile>
databricks bundle deploy   --target dev --profile <profile>
databricks bundle run dp_e2e_pipeline --target dev --profile <profile>
```

The bundle deliberately does *not* hard-code a `workspace.host`; the
host comes from the profile so the same bundle can be deployed to any
workspace. The `dev` target deploys to
`/Workspace/Users/<you>/.bundle/dp_e2e/dev/files/`.

Variables (override at the CLI with `--var foo=bar`):

| Variable | Default | Purpose |
| --- | --- | --- |
| `catalog_demo` | `data_products_demo` | Medallion catalog |
| `catalog_published` | `data_products_published` | Publication catalog |
| `source_start_date` | `2026-02-01` | First date of synthetic source data |
| `source_end_date` | `2026-04-30` | Last date of synthetic source data |

---

## Demo walkthrough

`src/notebooks/99_demo.py` is meant to be run cell-by-cell in front of
an audience. After deploy + at least one successful job run, it covers:

1. The landing volume + source ODCS contract; live source validation.
2. The medallion layers in `data_products_demo` (note: gold contains
   only internal marts).
3. The three published data products and their UC tags
   (`certified=true` + contract pointer).
4. A live `contract_validator` run against the published table.
5. `odcs_contract_generator` building a starter contract from any UC
   table.
6. The SQL-callable governance UDFs + `CALL ... validate_published_table`
   procedure.
7. A deliberate negative case: a broken table that violates the
   `valueInSet` rule on `hub`; the validator catches it and the
   procedure raises a clear exception.

---

## Extending: adding a new data product

To publish a fourth gold table, you change four things:

1. **Contract** — add `contracts/published_<new_name>.odcs.yaml`. It
   gets copied into the published-contracts volume on the next run by
   `00_setup_and_generate`.
2. **Mart builder** — implement `build_<new_name>(spark, catalog_demo)`
   in `src/lib/gold_marts.py` and register it in `PUBLISHED_MARTS`.
3. **Job tasks** — add a `publish_<new_name>` task and a sibling
   `validate_published_<new_name>` task in
   `resources/data_product_pipeline.job.yml`, both parameterized by
   `table_name: <new_name>`.
4. Deploy and run.

To add a new *internal* mart instead, only step 2 changes — register
in `INTERNAL_MARTS`, no new tasks needed; `04_internal_gold.py` walks
the registry.

---

## Limitations & notes

- **Synthetic data**: trading and storage CSVs are generated by
  `src/lib/data_gen.py` with a fixed seed. Not real production data.
- **Certified badge**: uses the official UC system-governed tag
  `system.certification_status = certified` (set via `SET TAG ON TABLE
  ... \`system.certification_status\` = \`certified\``). This is the
  public-preview UC Catalog Asset Certification feature, not a custom
  user tag. Allowed values: `certified`, `deprecated`. Regular
  user-defined tag keys can't contain `.`/`=`/`/`, so the
  `data_product_*` companion tags use snake_case.
- **`SQL SECURITY INVOKER`**: required clause on `CREATE PROCEDURE`
  in this workspace.
- **UC Python UDFs can't read `/Volumes/`**: the parsers therefore
  accept YAML *content* (loaded by the caller via `read_files()` or by
  the procedure itself via `EXECUTE IMMEDIATE`). This is a known UC
  sandbox limitation, not a bug in this demo.
- **DBSQL stored procedures**: require DBR 17.0+ / a recent DBSQL
  warehouse. Pro and Serverless SQL warehouses both work.
- **Terraform key workaround**: `DATABRICKS_TF_EXEC_PATH` +
  `DATABRICKS_TF_VERSION` env vars are needed because the bundled
  Terraform's signing key is expired. Set them once per shell.
- **OAuth**: per the user's global preference, this demo uses the
  CLI's OAuth-based profile auth (no PATs).

## Disclaimer:
- The sample app provided is intended to aid in getting started and may not be production-ready. The code does not have any guarantees/warantees/support. Use it at your own risk.
- This repo contains AI generated elements.
