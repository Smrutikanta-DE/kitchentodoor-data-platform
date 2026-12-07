# KitchenToDoor Data Platform

An end-to-end data engineering project for a fictional food-delivery company, built on free-tier Azure and Databricks accounts. Order events reach a Databricks medallion pipeline (Bronze, Silver, Gold) in two ways: as **daily files** moved by Azure Data Factory, and as a **stream** through Azure Event Hubs. Both paths feed the same tables and end up on an operations dashboard. Data quality problems are planted on purpose, caught by data contract rules and quarantined instead of silently dropped.

![KitchenToDoor Operations dashboard, top half](docs/dashboard-1.png)

![KitchenToDoor Operations dashboard, bottom half](docs/dashboard-2.png)

## What it does

- **Simulates the KitchenToDoor app.** A Python generator writes one JSON Lines file per day. Every order walks through PLACED, ACCEPTED, PREPARED, PICKED_UP and DELIVERED, or is CANCELLED before pickup.
- **Plants realistic problems.** About 2% duplicate events, 3% late events, 1% missing city, 1% bad amounts and 0.5% unknown event types.
- **Batch path.** An Azure Data Factory pipeline copies each day's file from the app's `source` container to the `landing` container, then starts the Databricks job.
- **Streaming path.** A Python producer sends events one by one to an Azure Event Hubs hub, and a Databricks notebook reads them through the Kafka-compatible endpoint into the same Bronze table.
- **Cleans and models the data.** Databricks builds Bronze (raw), Silver (validated, deduplicated, typed) and Gold (business tables) with tests that fail the job if the numbers do not add up.
- **Shows the result.** A published Databricks AI/BI dashboard reads the Gold tables.

## Architecture

```mermaid
flowchart LR
    GEN["Python order event generator"] -->|"daily .jsonl file"| SRC[("ADLS Gen2: source")]
    GEN -->|"event by event, key = order_id"| EH["Azure Event Hubs: hub orders"]
    SRC -->|"ADF Copy activity"| LAND[("ADLS Gen2: landing, date=YYYY-MM-DD")]
    KV["Azure Key Vault"] -.->|"Databricks token"| ADF
    ADF["Azure Data Factory pipeline"] -->|"Jobs API run-now"| JOB
    LAND --> BRONZE
    EH -->|"Kafka protocol"| STREAM["Streaming notebook: micro-batch, on demand"]
    STREAM --> BRONZE
    subgraph JOB["Databricks job: daily, 3 tasks"]
        BRONZE["Bronze: raw lines"] --> SILVER["Silver: validated and deduplicated"]
        SILVER --> GOLD["Gold: fact_orders and KPI tables"]
    end
    SILVER -.->|"failed rules"| QUAR["Quarantine table"]
    GOLD --> DASH["AI/BI dashboard"]
    QUAR --> DASH
    ADF -.->|"failed run"| ALERT["Azure Monitor alert, email"]
```

## Tech stack

| Area | Tools |
|---|---|
| Storage | Azure Data Lake Storage Gen2 (hierarchical namespace, Hive-style `date=` folders) |
| Orchestration | Azure Data Factory: parameterised dataset, Copy activity, Web activities, schedule trigger |
| Streaming | Azure Event Hubs (Kafka-compatible endpoint, partition key), Spark Structured Streaming with `availableNow` micro-batches |
| Secrets | Azure Key Vault (RBAC), Databricks secret scope, least-privilege SAS token and send-only / listen-only Event Hubs keys |
| Processing | Databricks (Free Edition, serverless), PySpark, Delta Lake, Auto Loader |
| Serving | Databricks AI/BI dashboard |
| Monitoring | Azure Monitor alert and action group on failed pipeline runs |
| Language and tooling | Python (the generator uses the standard library only; the Event Hubs producer uses `azure-eventhub`), SQL, Git and GitHub, VS Code |

## Data layers

| Layer | Table | Contents |
|---|---|---|
| Bronze | `bronze.order_events_raw` | Every line exactly as received, from a file or from the event hub, plus where it came from (file path, or hub partition and offset) and when it was loaded. No cleaning. |
| Silver | `silver.order_events` | Events that pass every rule of the data contract, one row per `event_id`, real column types, money as DECIMAL(12,2) |
| Silver | `silver.order_events_quarantine` | Events that broke at least one rule, kept with the list of broken rules |
| Gold | `gold.fact_orders` | One row per order: timestamp of each step, status, amounts, durations. Business day is the IST date. |
| Gold | `gold.daily_city_kpis` | Orders, cancellations and revenue per day and city |
| Gold | `gold.delivery_performance` | Average and p90 delivery time, share of orders within the 60-minute target |
| Gold | `gold.restaurant_performance` | Orders, cancellations and cooking time per restaurant |

## Data quality

The rules come from the [data contract](data_contracts/order_events_contract.md) and are written as one line each in the Silver notebook. A rule that cannot be checked because the value is missing counts as failed.

Every run ends with tests that stop the job on failure:

- **Reconciliation (Silver):** bronze rows = silver rows + quarantined rows + duplicates removed.
- **Uniqueness (Silver):** no duplicate `event_id`.
- **Totals (Gold):** `fact_orders` equals the ORDER_PLACED events in Silver, and the KPI revenue equals the revenue in `fact_orders`.
- **Sanity (Gold):** rates stay between 0 and 1, and no step has negative duration.

Results for the 27 Nov to 6 Dec 2026 load (9 daily files by batch, plus 6 Dec by stream):

| Check | Value |
|---|---|
| Raw events in Bronze | 9,857 |
| Clean events in Silver | 9,514 |
| Quarantined events | 152 |
| Duplicate events removed | 191 |
| Orders in `fact_orders` | 1,955 |

The duplicates include 20 events that were deliberately sent to the hub twice to test replay. The dashboard counters were checked against a fresh recalculation from `fact_orders`, and the order count against the ORDER_PLACED events in Silver.

## Key design decisions

- **Bronze keeps raw text.** Nothing is lost, and Silver can be rebuilt from Bronze at any time.
- **Silver is a full refresh.** A rule change applies to all history at once, and a rerun can never create duplicates.
- **Quarantine instead of delete.** Bad events stay visible with the reason, so the data team can fix the source.
- **Money is DECIMAL, not float.** Floats cannot store values like 0.10 exactly.
- **Times are stored in UTC and converted in Gold.** The business reads days in IST, so the conversion happens once, in one place.
- **No secrets in code.** Tokens live in Key Vault and a Databricks secret scope, and the producer reads its key from a git-ignored `.env` file.
- **Least privilege.** The producer can only send, Databricks can only listen, and the storage token can only read and list one container.
- **One Bronze table for both paths.** Event Hubs delivers at least once, so replays and duplicates are expected. Silver removes them by `event_id`, so the stream needs no special handling.
- **Partition key = `order_id`.** All events of one order go to the same partition, so the steps of an order stay in order.
- **Loads are repeatable.** Copying a file again does nothing, Auto Loader loads each file once, and the stream checkpoint remembers its position in each partition.

## Run the generator

Python 3.10 or newer, no packages to install.

```
python generator/order_event_generator.py --date 2026-12-01 --seed 42
```

| Option | Meaning |
|---|---|
| `--date` | Day to generate, `YYYY-MM-DD` (default: yesterday in IST) |
| `--orders` | Number of orders on that day (default 200) |
| `--seed` | Same seed and date give the same file every time |
| `--output-dir` | Output folder (default `generator/output`) |

The Azure and Databricks parts need your own free accounts. Create the resources in the order the pipeline uses them: storage account, Data Factory, Key Vault, Databricks secret scope, then the Databricks job.

## Run the tests

```
python -m pip install -r requirements-dev.txt
python -m pytest
```

The tests need no Azure or Databricks account. They check that the generator follows the data contract (field list, ID formats, order lifecycle, repeatable output, and that the deliberate data quality problems are planted at the promised rates) and that the Event Hubs producer picks the right partition key and reads its `.env` file correctly. The pipeline's own checks (reconciliation, uniqueness, totals) run as assertions inside the Databricks notebooks on every job run.

## Run the streaming path

Needs an Azure Event Hubs namespace (Standard tier, because Databricks reads through the Kafka endpoint) with a hub called `orders`.

1. Create a send-only access policy on the hub and put its connection string in a `.env` file in the project root (git-ignored):

   ```
   EVENTHUB_SEND_CONNECTION_STRING=...
   ```

2. Store a listen-only connection string in the Databricks secret scope as `eventhub-listen-connection-string`.
3. Send a generated day to the hub:

   ```
   python -m pip install -r requirements.txt
   python generator/send_to_event_hub.py --date 2026-12-06
   ```

4. Run `databricks/bronze/01b_bronze_order_events_stream.py` in Databricks, then the daily job to refresh Silver and Gold.

## Project structure

```
adf/                Data Factory pipeline, trigger, dataset and linked services (JSON)
data_contracts/     data contract for order events (v1.0)
generator/          Python event generator and Event Hubs producer
databricks/
  bronze/           ADLS landing to Delta (Auto Loader), Event Hubs to Delta (streaming)
  silver/           validation, deduplication, quarantine
  gold/             fact table and KPI tables
docs/               dashboard queries and screenshots
tests/              automated tests for the generator and the producer helpers
requirements.txt    Python package for the Event Hubs producer
requirements-dev.txt  test tooling (pytest)
```

## Limitations

- The `restaurant_id` check validates the format only. A lookup against a restaurant reference table is not built yet.
- Source files are generated by hand for now, so the daily schedule trigger is paused whenever no file exists for the next day.
- The streaming notebook runs on demand and is not part of the daily job, because the Event Hubs namespace is deleted after testing to avoid its daily cost. Running it again means creating a new namespace and keys.
- Built on Free Edition and a free Azure credit, so it uses serverless compute only and is not tuned for large volumes.

## Roadmap

- Restaurant reference data and a lookup rule in Silver.
