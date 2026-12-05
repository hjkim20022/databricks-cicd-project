# Retail sales validation with Databricks and PySpark

**HeeJung Kim** · PySpark · Delta Lake · GitHub Actions

A duplicate order can inflate reported sales even when every individual revenue calculation is correct. This batch pipeline checks order IDs before writing Silver transactions or Gold category totals. It then reconciles the two totals and reads the saved Delta tables back to verify the result.

| Verification | Result from the sample run |
|---|---|
| Valid input | Five sales records passed all eight Silver checks. |
| Deliberate duplicate | The duplicate-order check identified one invalid record and stopped the test before the write step. |
| Saved Delta tables | Five Silver rows and two Gold category rows both summed to **4,850**. Electronics accounted for **4,000** and furniture for **850**. |

[Databricks test evidence](docs/evidence/README.md) · [GitHub Actions test runs](https://github.com/hjkim20022/databricks-cicd-project/actions/workflows/python-ci.yml) · [PySpark tests](tests/test_data_quality.py)

![Databricks output identifying the duplicate order](docs/evidence/03-duplicate-detection.png)

## How the pipeline works

1. Read the source CSV from a Unity Catalog volume and cast the transaction fields.
2. Calculate line revenue as quantity multiplied by price. Check for a nonempty dataset, missing fields, blank identifiers, duplicate order IDs, invalid dates, invalid quantities or prices, and inconsistent revenue.
3. Aggregate revenue by category and reconcile Gold revenue to Silver within 0.01.
4. Write the Silver and Gold Delta tables in sequence, then verify their row counts. The two writes are separate operations.

| File | Purpose |
|---|---|
| [Databricks notebook](notebooks/bronze_to_silver_notebook.py) | Runs the batch pipeline and writes Delta output. Also available in [notebook format](notebooks/bronze_to_silver_notebook.ipynb). |
| [Data-quality rules](pipelines/data_quality.py) | Implements the Silver checks and Gold reconciliation. |
| [Test workflow](.github/workflows/python-ci.yml) | Runs pytest with local Spark on GitHub Actions and uploads a JUnit report. |
| [Local CSV example](pipelines/etl_pipeline.py) | Uses pandas to produce Silver and Gold CSVs from the sample file. |

## Running tests

Use Python 3.11 and Java 17 from the repository root.

```bash
python -m pip install -r requirements.txt
python -m pytest -q --junitxml=pytest-results.xml
```

[CI run 81](https://github.com/hjkim20022/databricks-cicd-project/actions/runs/40662058330) recorded 23 passing tests. The workflow history links each run to its commit.

## Databricks execution

The notebook reads `/Volumes/retail_sales_catalog/default/bronze_data/sales_data.csv`. Its default outputs are `retail_sales_catalog.default.silver_sales` and `retail_sales_catalog.default.gold_sales_summary`. Select the intended output tables before running the notebook.

The documented October 2026 run used isolated test tables. The evidence includes the [Silver checks](docs/evidence/01-silver-quality-pass.png), [Gold reconciliation](docs/evidence/gold_reconciliation_evidence_verified.png) and [independent read of both saved tables](docs/evidence/04-saved-delta-validation.png). The Databricks workspace controls scheduling and alerts. GitHub Actions tests the code on each push or pull request.

[Data-quality rules and scope](docs/data_quality.md) · [Architecture](docs/project_architecture.md) · [GitHub profile](https://github.com/hjkim20022)
