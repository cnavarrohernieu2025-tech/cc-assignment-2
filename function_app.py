import csv
import io
import json
import logging
import os
from collections import defaultdict

import azure.durable_functions as df
import azure.functions as func
from azure.storage.blob import BlobServiceClient

app = df.DFApp(http_auth_level=func.AuthLevel.ANONYMOUS)


def _get_blob_service_client() -> BlobServiceClient:
    conn_str = os.environ["AzureWebJobsStorage"]
    return BlobServiceClient.from_connection_string(conn_str)


# 1. Event Grid Blob Trigger (Azure production path)
@app.blob_trigger(
    arg_name="blob",
    path="uploads/{name}",
    connection="AzureWebJobsStorage",
    source=func.BlobSource.EVENT_GRID,
)
@app.durable_client_input(client_name="client")
async def blob_trigger(blob: func.InputStream, client: df.DurableOrchestrationClient):
    blob_name = blob.name.split("/")[-1]
    logging.info("Event Grid blob trigger fired for: %s (%s bytes)", blob_name, blob.length)

    csv_text = blob.read().decode("utf-8")
    payload = {"file_name": blob_name, "csv_text": csv_text}

    instance_id = await client.start_new("process_file_orchestrator", None, payload)
    logging.info("Started orchestration %s for %s", instance_id, blob_name)


# 2. HTTP Starter (local dev + direct invocation / cold-start benchmarking)
@app.route(route="orchestrators/{functionName}", methods=["POST", "GET"])
@app.durable_client_input(client_name="client")
async def http_start(req: func.HttpRequest, client: df.DurableOrchestrationClient):
    function_name = req.route_params.get("functionName")
    file_name = req.params.get("file", "sales.csv")
    upload_container = os.environ.get("UPLOAD_CONTAINER", "uploads")

    try:
        body = req.get_json()
    except ValueError:
        body = {}

    csv_text = body.get("csv_text")
    if not csv_text:
        blob_service = _get_blob_service_client()
        blob_client = blob_service.get_blob_client(container=upload_container, blob=file_name)
        if blob_client.exists():
            csv_text = blob_client.download_blob().readall().decode("utf-8")
        elif os.path.exists(file_name):
            with open(file_name, "r", encoding="utf-8") as f:
                csv_text = f.read()
        else:
            return func.HttpResponse(
                json.dumps({"error": f"File '{file_name}' not found in blob storage or locally."}),
                status_code=404,
                mimetype="application/json",
            )

    payload = {"file_name": file_name, "csv_text": csv_text}
    instance_id = await client.start_new(function_name, None, payload)
    logging.info("HTTP starter triggered orchestration %s for %s", instance_id, file_name)
    return client.create_check_status_response(req, instance_id)


# 3. Durable Orchestrator — Fan-Out / Fan-In
@app.orchestration_trigger(context_name="context")
def process_file_orchestrator(context: df.DurableOrchestrationContext):
    payload = context.get_input()
    file_name = payload["file_name"]
    csv_text = payload["csv_text"]
    chunk_size = int(os.environ.get("CHUNK_SIZE", "100"))

    reader = csv.DictReader(io.StringIO(csv_text))
    rows = list(reader)

    chunks = [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]

    # Fan-out: schedule all chunk activities in parallel (NO yield inside loop)
    tasks = [
        context.call_activity("process_chunk", {"chunk_index": idx, "rows": chunk})
        for idx, chunk in enumerate(chunks)
    ]
    chunk_results = yield context.task_all(tasks)

    # Fan-in: aggregate partial metrics across all chunks
    total_rows = 0
    total_revenue = 0.0
    by_country = defaultdict(lambda: {"orders": 0, "revenue": 0.0})
    by_category = defaultdict(lambda: {"orders": 0, "revenue": 0.0})

    for res in chunk_results:
        total_rows += res["row_count"]
        total_revenue += res["revenue"]
        for country, stats in res["by_country"].items():
            by_country[country]["orders"] += stats["orders"]
            by_country[country]["revenue"] = round(
                by_country[country]["revenue"] + stats["revenue"], 2
            )
        for category, stats in res["by_category"].items():
            by_category[category]["orders"] += stats["orders"]
            by_category[category]["revenue"] = round(
                by_category[category]["revenue"] + stats["revenue"], 2
            )

    summary = {
        "file_name": file_name,
        "processed_at_utc": context.current_utc_datetime.isoformat(),
        "chunk_size": chunk_size,
        "chunks_processed": len(chunks),
        "total_rows": total_rows,
        "total_revenue": round(total_revenue, 2),
        "average_order_value": round(total_revenue / total_rows, 2) if total_rows else 0.0,
        "by_country": dict(by_country),
        "by_category": dict(by_category),
    }

    summary_blob_path = yield context.call_activity("write_summary", summary)
    return {"summary_blob": summary_blob_path, "summary": summary}


# 4. Activity Function — Process a single chunk of records
@app.activity_trigger(input_name="chunkPayload")
def process_chunk(chunkPayload: dict) -> dict:
    rows = chunkPayload["rows"]
    row_count = 0
    revenue = 0.0
    by_country = defaultdict(lambda: {"orders": 0, "revenue": 0.0})
    by_category = defaultdict(lambda: {"orders": 0, "revenue": 0.0})

    for row in rows:
        amount = float(row["amount"])
        country = row["country"]
        category = row["category"]

        row_count += 1
        revenue += amount
        by_country[country]["orders"] += 1
        by_country[country]["revenue"] = round(by_country[country]["revenue"] + amount, 2)
        by_category[category]["orders"] += 1
        by_category[category]["revenue"] = round(by_category[category]["revenue"] + amount, 2)

    return {
        "chunk_index": chunkPayload["chunk_index"],
        "row_count": row_count,
        "revenue": round(revenue, 2),
        "by_country": dict(by_country),
        "by_category": dict(by_category),
    }


# 5. Activity Function — Persist final summary JSON to Blob Storage
@app.activity_trigger(input_name="summary")
def write_summary(summary: dict) -> str:
    summary_container = os.environ.get("SUMMARY_CONTAINER", "summaries")
    base_name = os.path.splitext(summary["file_name"])[0]
    out_blob_name = f"{base_name}_summary.json"

    blob_service = _get_blob_service_client()
    blob_client = blob_service.get_blob_client(container=summary_container, blob=out_blob_name)
    blob_client.upload_blob(json.dumps(summary, indent=2), overwrite=True)

    return f"{summary_container}/{out_blob_name}"
