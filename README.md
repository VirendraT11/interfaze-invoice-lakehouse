# Invoice Lakehouse: Incremental Invoice Ingestion with Interfaze on Databricks Free Edition

An end-to-end data engineering project that turns invoice images into validated, queryable Delta tables. [Interfaze](https://interfaze.ai) extracts typed fields and OCR evidence, and a medallion pipeline (Bronze, Silver, Gold) on Databricks Free Edition handles ingestion, validation, quarantine and reporting.

Everything here runs on **Databricks Free Edition** (serverless compute, Unity Catalog, Delta Lake, Auto Loader, Jobs) with **synthetic invoices only**.

## Problem statement

Finance and operations teams receive invoices as scanned images and PDFs. Turning them into reliable tables needs more than OCR:

- extraction has to be accurate and cheap enough to run at volume,
- re-runs must not pay for, or load, the same file twice,
- bad records (wrong totals, duplicates, low-quality scans) must be caught and kept visible instead of silently loaded or dropped.

## Business use cases

- Accounts payable automation: invoice to structured record
- Spend analytics by vendor and month
- Data-quality monitoring of an AI extraction step (confidence, cost, latency)
- Review queues for records a human should check

## Architecture

```mermaid
flowchart LR
  A[Invoice images<br/>landing_pdf volume] --> B[Extractor<br/>Interfaze API]
  B -->|JSON + OCR evidence| C[(landing_json volume)]
  C --> D[Auto Loader]
  D --> E[(Bronze<br/>raw JSON + file metadata)]
  E --> F[(Silver<br/>validated invoices)]
  E --> G[(Quarantine<br/>failed rows + reasons)]
  F --> H[(Gold<br/>vendor, monthly, quality)]
  G --> H
  H --> I[SQL / dashboards]
```

Orchestrated by a four-task Databricks Job: `extract` → `bronze` → `silver` → `gold`.

### Design decisions

| Decision | Why |
|---|---|
| Extraction runs as a separate step that writes JSON files to a volume | Decouples the paid API call from ingestion. Re-ingesting never re-calls the API, and Bronze keeps the full raw response for replay. |
| Bronze stores the raw JSON string plus file metadata, with no parsing | Parsing rules can change without re-extracting. If a Silver rule is wrong, fix it and rebuild from untouched Bronze. |
| Output file named after the source file, and existing outputs skipped | Idempotent extraction: a re-run costs zero API calls. The file hash is stored for lineage, but is not the idempotency key (see "Duplicate handling"). |
| Auto Loader with `availableNow` | Incremental ingestion with checkpointing, and it works on serverless compute. |
| Quarantine table with a list of failure reasons | Bad rows stay visible and countable. Nothing is dropped silently. |
| Hard-fail rules vs. a soft review flag | A single hesitant OCR word shouldn't reject a correct invoice, so minimum word confidence only flags for review. |

## Technology stack

| Component | Purpose |
|---|---|
| Databricks Free Edition (serverless) | Compute and notebooks |
| Unity Catalog (`workspace.interfaze_invoices`) | Schema, tables, volumes |
| Interfaze API (`interfaze-beta`) | OCR plus schema-bound JSON extraction, OpenAI-compatible endpoint |
| Auto Loader | Incremental file ingestion with checkpoints |
| Delta Lake | Storage for Bronze, Silver, Gold, Quarantine |
| PySpark and SQL | Transformations and validation |
| Databricks Jobs | Orchestration |

## Pipeline layers

| Layer | Table | Contents |
|---|---|---|
| Bronze | `bronze_invoices` | Raw extractor JSON, source path, file size and modification time, ingest timestamp |
| Silver | `silver_invoices` | Typed fields, line items, line-item sum, OCR confidence, `needs_review` flag |
| Quarantine | `quarantine_invoices` | Rows that failed a hard rule, with `failure_reasons` |
| Gold | `gold_vendor_spend`, `gold_monthly_spend`, `gold_quarantine_reasons`, `gold_extraction_quality` | Aggregates, rejection counts, pipeline health (files, tokens, latency) |

### Validation rules

| Rule | Type | Outcome |
|---|---|---|
| Missing vendor, invoice number, total, or empty line items | Hard | Quarantine: `missing_required_field` |
| Unparseable invoice date | Hard | Quarantine: `bad_date` |
| Line items don't sum to total (tolerance 0.01) | Hard | Quarantine: `total_mismatch` |
| Average OCR word confidence below 0.95 (or null) | Hard | Quarantine: `low_avg_confidence` |
| Repeated invoice number (first file kept) | Hard | Quarantine: `duplicate_invoice_no` |
| Minimum OCR word confidence below 0.5 | Soft | Kept in Silver with `needs_review = true` |

Thresholds were chosen from the confidence distribution of 20 sample invoices and need recalibration on real data.

## Repository structure

```
interfaze-invoice-lakehouse/
├── notebooks/
│   ├── 00_setup.ipynb      # schema, volumes, synthetic invoice generators
│   ├── 02_extract.ipynb    # Interfaze extraction -> landing_json
│   ├── 03_bronze.ipynb     # Auto Loader -> bronze_invoices
│   ├── 04_silver.ipynb     # validation rules, Silver/Quarantine, unit tests
│   └── 05_gold.ipynb       # Gold marts
├── docs/screenshots/
├── .gitignore
└── README.md
```

## Setup

You need a Databricks Free Edition workspace and an Interfaze API key.

1. **Outbound access.** Confirm the workspace can reach the API: `requests.get("https://api.interfaze.ai/v1")` should return an HTTP response (a 404 is fine). If it's blocked, run the extractor elsewhere and upload the JSON to the `landing_json` volume. The rest of the pipeline is unchanged.
2. **Create the schema and volumes** by running `00_setup`: schema `workspace.interfaze_invoices` and volumes `landing_pdf`, `landing_json`, `checkpoints`.
3. **Store the API key as a secret.** Run this once in a notebook, paste the key into the widget box, and never commit it:

```python
from databricks.sdk import WorkspaceClient
dbutils.widgets.text("interfaze_key", "", "Paste Interfaze API key")
# paste the key into the widget, then:
w = WorkspaceClient()
try:
    w.secrets.create_scope(scope="interfaze")
except Exception:
    pass  # scope may already exist
w.secrets.put_secret(scope="interfaze", key="api_key",
                     string_value=dbutils.widgets.get("interfaze_key").strip())
dbutils.widgets.remove("interfaze_key")
```

## Run

1. Run the sample-invoice generator in `00_setup` to create 20 synthetic invoices.
2. Run `02_extract`, then `03_bronze`, `04_silver` and `05_gold` in order, or create a Job with those four tasks, each depending on the previous one, on serverless compute.
3. To test incremental behaviour, add new invoice images to `landing_pdf/invoices` and re-run the Job. Only new files are extracted and ingested.

## Results

### Sample run (22 invoices)

| Metric | Value |
|---|---|
| Files ingested (Bronze) | 22 |
| Valid invoices (Silver) | 19 |
| Quarantined | 3 (1 `total_mismatch`, 2 `duplicate_invoice_no`) |
| Flagged for review | 1 |
| Extraction accuracy on 20 clean synthetic invoices | 20/20 on vendor, invoice number, date, currency, total |
| Tokens used for all 22 files | about 200k (roughly 9k per invoice) |
| Latency per invoice | about 7 to 8 seconds in the first run |

Spend by vendor (Silver only, so rejected invoices don't inflate totals):

| Vendor | Invoices | Total spend (INR) |
|---|---|---|
| Greenfield Foods | 6 | 234,450 |
| Zenith Logistics | 6 | 227,710 |
| Acme Supplies Pvt Ltd | 4 | 160,070 |
| BlueOak Stationers | 1 | 43,060 |
| Nimbus Cloud Services | 2 | 15,990 |
| **Total** | **19** | **681,280** |

### Screenshots

![Job run](docs/screenshots/job_run.png)
![Catalog](docs/screenshots/catalog.png)
![Vendor spend](docs/screenshots/gold_vendor_spend.png)
![Quarantine](docs/screenshots/quarantine.png)
![Tests](docs/screenshots/tests_passed.png)

## Testing

| Test | Result |
|---|---|
| Silver rule unit tests (12 cases: valid, missing field, bad date, mismatch, tolerance and confidence boundaries, null confidence, duplicate, review flag, empty line items) | 12/12 passed |
| Planted failures in the 20-invoice set (wrong total, duplicate, blurred and rotated scan) | Wrong total and duplicate quarantined with the right reasons, blurred scan extracted correctly |
| Idempotency: re-run extraction, Bronze and Silver with no new files | No API calls, row counts unchanged |
| Incremental run with 1 new valid invoice and 1 exact duplicate | Only 2 API calls, Bronze +2, Silver +1, Quarantine +1 |
| Gold reconciliation (vendor and monthly totals equal Silver) | Passed |

### Duplicate handling

An exact duplicate file (identical pixels, different filename) is still extracted and ingested, and then rejected in Silver by invoice number. The file hash is stored in each record, so a production version could skip hash-identical files before calling the API and save that cost.

## Known limitations

- Synthetic invoices with clean fonts and mild noise. Real scans will be harder, so the 20/20 accuracy is not a real-world estimate.
- Only PNG invoices were tested. PDFs and audio were not.
- Confidence thresholds come from 20 samples.
- Silver and Gold are fully rebuilt on each run. This is simple and fine at this size, but won't scale.
- Extraction is sequential with a fixed pause between calls, with no parallelism.
- No scheduling, alerting or dashboard.
- Single currency, with no currency conversion.
- The extractor depends on a third-party API and on outbound network access from the workspace.

## What production would do differently

- Cloud-storage events with Auto Loader file notification, not a manual drop
- Incremental `MERGE` into Silver and Gold, or materialized views
- Skip API calls for hash-identical files
- Parallel extraction with rate limiting and a dead-letter queue
- Alerting on failed tasks and on rising quarantine rates
- A secret scope with managed access control, and a data-processing agreement before real invoices go to a third party
- Calibrate thresholds on a labelled set of real invoices

## Future enhancements

- PDF and multi-page support
- Human-review workflow that writes corrections back into Silver
- Vendor master-data validation
- Dashboard for spend and extraction quality
- Benchmark Interfaze against a general-purpose LLM on the same invoices for accuracy, cost and latency
