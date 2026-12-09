# SaaS Revenue Pipeline

An end-to-end, batch-driven **medallion architecture** on Databricks that ingests Stripe-style subscription events, Salesforce opportunities, and product usage events, then produces **MRR (Monthly Recurring Revenue)** reporting with full **MRR movement analysis** (new, expansion, contraction, churn, reactivation) — plus automated reconciliation tests that prove the numbers add up.

Built as a **Databricks Asset Bundle (DAB)** with a serverless Lakeflow/Spark Declarative Pipeline and a multi-task orchestration job.

---

## Architecture

```
                ┌─────────────────────────────────────────────────────────┐
                │  /Volumes/workspace/revenue_ops/landing/                │
                │    stripe/      salesforce/      usage/                 │
                └───────┬─────────────┬──────────────┬────────────────────┘
                        │             │              │
              Auto Loader (cloudFiles) + explicit schemas
                        │             │              │
        ┌───────────────▼─────────────▼──────────────▼───────────────┐
        │ BRONZE  raw_subscription_events · raw_opportunities        │
        │         raw_usage_events                                   │
        └───────────────┬─────────────┬──────────────┬───────────────┘
                        │             │              │
        ┌───────────────▼─────────────▼──────────────▼───────────────┐
        │ SILVER  current_subscriptions (SCD Type 2 via Auto CDC)    │
        │         clean_opportunities · clean_usage_events           │
        └───────────────┬────────────────────────────────────────────┘
                        │
        ┌───────────────▼────────────────────────────────────────────┐
        │ GOLD    mrr_current (point-in-time MRR)                    │
        │         mrr_movements (monthly MRR bridge by customer)     │
        └───────────────┬────────────────────────────────────────────┘
                        │
        ┌───────────────▼────────────────────────────────────────────┐
        │ TESTS   check_mrr · check_movements  (fail the job)        │
        └────────────────────────────────────────────────────────────┘
```

---

## Repository layout

```
.
├── databricks.yml                  # Bundle: pipeline + orchestration job
├── src
│   ├── generator
│   │   ├── stripe_events.ipynb     # Synthetic Stripe subscription events + answer key
│   │   ├── salesforce_opps.ipynb   # Synthetic Salesforce opportunity CSV
│   │   └── usage_events.ipynb      # Synthetic product usage events
│   └── pipeline
│       ├── bronze.ipynb            # Auto Loader ingestion (3 sources)
│       ├── silver.ipynb            # SCD2 subscriptions + cleaned sources
│       └── gold.ipynb              # mrr_current + mrr_movements
└── tests
    ├── check_mrr.sql.dbquery.ipynb        # MRR vs. expected answer key
    └── check_movements.sql.dbquery.ipynb  # MRR bridge identity check
```

---

## Data model

### Bronze — raw, append-only
| Table | Source | Format |
|---|---|---|
| `raw_subscription_events` | Stripe-like events | JSON, explicit nested schema |
| `raw_opportunities` | Salesforce exports | CSV with header |
| `raw_usage_events` | Product telemetry | JSON |

All bronze tables capture `_source_file` and `_ingested_at`.

### Silver — conformed
- **`current_subscriptions`** — SCD Type 2 history of subscriptions, built from `subscription_events_flat` with `dp.create_auto_cdc_flow(keys=["subscription_id"], sequence_by="event_ts", stored_as_scd_type=2)`. Emits `__START_AT` / `__END_AT`.
- **`clean_opportunities`** — trimmed/typed opportunities, null-key rows dropped.
- **`clean_usage_events`** — typed usage events, null-key rows dropped.

### Gold — analytics-ready
- **`mrr_current`** — active subscriptions as of now, grouped by plan: `active_subscriptions`, `mrr_cents`.
- **`mrr_movements`** — one row per customer per month with a movement classification:
  - `new` — 0 → >0 and never active before
  - `reactivation` — 0 → >0 after prior activity
  - `expansion` — MRR increased while active
  - `contraction` — MRR decreased but still > 0
  - `churn` — >0 → 0

  Each row carries `prev_mrr_cents`, `mrr_cents`, and `mrr_change_cents`. Annual plans are normalized with `amount_cents DIV 12`.

---

## Getting started

### Prerequisites
- A Databricks workspace with **Unity Catalog** and **serverless** enabled.
- Databricks CLI configured (`databricks auth login`).

### Deploy and run

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run run_batch -t dev
```

The `run_batch` job executes, in order:

1. `gen_stripe`, `gen_salesforce`, `gen_usage` (parallel) — write synthetic data to the landing volume and create the `expected_mrr` answer key.
2. `run_medallion` — refreshes the medallion pipeline.
3. `validate_mrr`, `validate_movements` (parallel) — assertion queries that **fail the job** if reconciliation breaks.

---

## Validation

| Notebook | What it proves |
|---|---|
| `tests/check_mrr.sql.dbquery` | `mrr_current` total equals the generator's independent answer key, and the row count in `raw_subscription_events` equals the cumulative event count — i.e. **no duplicates, no lost events**. |
| `tests/check_movements.sql.dbquery` | For every month: `opening_mrr + Σ(movements) = closing_mrr` — the **MRR bridge identity** holds. |

Both use `assert_true(...)`, so a violated invariant raises an error and marks the task failed.

---

## Configuration

| Setting | Value | Where |
|---|---|---|
| Catalog | `workspace` | `databricks.yml`, generators, tests |
| Schema | `revenue_ops` | `databricks.yml`, generators, tests |
| Landing volume | `/Volumes/workspace/revenue_ops/landing` | generators, `bronze.ipynb` |
| Stripe landing override | `spark.conf` key `landing_path` | `bronze.ipynb` (falls back to the default path) |
| Compute | Serverless | `databricks.yml` |
| Target | `dev` (development mode, default) | `databricks.yml` |

> Salesforce and usage landing paths are currently hard-coded in `bronze.ipynb`; the Stripe path can be overridden per-pipeline via the `landing_path` Spark conf.

---

## Simulating incremental batches

The generators write a single batch controlled by `WRITE_BATCH` (currently `1`):

```python
WRITE_BATCH = 1
```

To exercise incremental processing:

1. Set `WRITE_BATCH = 2` in `stripe_events.ipynb`, `salesforce_opps.ipynb`, and `usage_events.ipynb`.
2. Re-run `run_batch`.

Because each batch is written to a new file (`batch_0002.json`, etc.) and Auto Loader tracks files, the pipeline processes only the new data. The `check_mrr` test automatically selects the `expected_mrr` row matching the number of distinct source files, so it validates the correct cumulative state.


---

## License

MIT — see [LICENSE](LICENSE).

Copyright (c) 2026 samuel-jinadu