# Assignment 2 — Event-Driven Durable Processing Pipeline

Event-driven serverless CSV processing pipeline on **Azure Functions (Python 3.12, Flex Consumption)**, **Azure Event Grid**, and **Azure Durable Functions** using the **fan-out / fan-in** pattern.

## Dataset & Architecture
- **Dataset:** Synthetic e-commerce sales data (`sales.csv`, **10,000 rows**, ~430 KB) generated via `generate_data.py` with schema `order_id,country,category,amount,timestamp`.
- **Event Grid Blob Trigger (`blob_trigger`):** Uses `@app.blob_trigger(..., path="uploads/{name}", source=func.BlobSource.EVENT_GRID)` on Flex Consumption to react to `Microsoft.Storage.BlobCreated` events from the `uploads` Event Grid subscription.
- **HTTP Starter (`http_start`):** Exposes `POST /api/orchestrators/process_file_orchestrator?file=sales.csv` for local testing and latency benchmarking.
- **Fan-Out / Fan-In (`process_file_orchestrator`):** Splits the 10,000 rows into `100` chunks (`CHUNK_SIZE=100`), schedules all `process_chunk` activities into a list **without `yield` inside the loop**, awaits `yield context.task_all(tasks)` for parallel execution, aggregates metrics, and persists `summaries/<file>_summary.json` via `write_summary`.
- **Config Hygiene:** Reads `AzureWebJobsStorage`, `UPLOAD_CONTAINER`, `SUMMARY_CONTAINER`, and `CHUNK_SIZE` from application settings; `local.settings.json` is excluded via `.gitignore`.

## How to Run Locally & Deploy to Azure
- **Local:** Run `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python3 generate_data.py && func start`, then POST to `http://localhost:7071/api/orchestrators/process_file_orchestrator?file=sales.csv`.
- **Azure:** Deployed to Flex Consumption `func-cc-a2-31026840` (`francecentral`, Python 3.12, 2048 MB) with Storage `stcca22534528562` and Event Grid subscription `uploads` (`Microsoft.Storage.BlobCreated` -> `Host.Functions.blob_trigger`).
- **Evidence:** `evidence/sales_summary.json` (10,000 rows, 100 chunks, revenue `2,515,719.84`) and `evidence/cold_start_latency.txt`.

## Part C — Cost and Behaviour Analysis

### 1. Monthly Cost Calculation (Flex Consumption)
- **Pricing Source & Date:** Azure Functions Flex Consumption & Azure Storage/Event Grid Pricing (accessed 16 Dec 2026, France Central USD): $0.40 / 1M executions (250k free), $0.000026 / GB-s (100k GB-s free; instance = 2 GB), $0.60 / 1M Event Grid ops (100k free), $0.0184 / GB-mo Hot LRS + ~$0.002 / 10k storage ops.
- **Per-File (100 chunks):** 1 trigger + 3 orchestrator replays + 100 activities + 1 summary write = **105 executions/file**; 8.0s x 2 GB = **16.0 GB-s/file**; ~350 Durable Task storage ops/file.
- **100 files/month:** 10,500 executions ($0.00) + 1,600 GB-s ($0.00) + 100 events ($0.00) + storage/ops (~$0.01) = **~$0.01 / month**.
- **1,000,000 files/month:** 104.75M billable executions ($41.90) + 15.9M billable GB-s ($413.40) + 0.9M events ($0.54) + 431 GB ($7.93) + 350M ops ($70.00) = **~$533.77 / month**.

### 2. Cold Start Measurement & Mitigation
- **Measured (`evidence/cold_start_latency.txt`):** Idle/cold invocation took **5.83s** HTTP trigger latency (**12.55s** total orchestration); an immediate follow-up invocation took **21.54s** (**27.59s** total) as Flex Consumption provisioned a second worker under the 100-task queue burst (isolated warm trigger latency: **1.17s**).
- **Mitigation & Cost:** Configure **Always Ready (`minimumInstanceCount = 1`)** to keep one 2 GB worker pre-warmed. At $0.000016 / GB-s baseline memory reservation (730 h = 2,628,000 s/mo), 2,628,000 x 2 x $0.000016 = **$84.10 / month**.

### 3. Breaking Point at Scale
Breaks first on **Azure Storage Account Throughput (20,000 req/s account limit and 2,000 entities/s per Table partition)** for the Durable Task provider: at ~350 queue/table ops per file, **~60 concurrent uploads/second** (21,000 ops/s) triggers `429 / 503 ServerBusy` throttling. Passing `csv_text` in memory also hits the 64 KB Table property limit and risks OOM on a 2,048 MB worker for CSVs above ~50–100 MB.

### 4. AWS Equivalent
On AWS, **Amazon S3** (with **S3 Event Notifications**) triggers an **AWS Step Functions** workflow using a **Distributed Map** state that fans out CSV chunks across concurrent **AWS Lambda** (Python 3.12) workers, aggregates partial results in a reducer **AWS Lambda**, and writes the summary JSON back to **Amazon S3**.
