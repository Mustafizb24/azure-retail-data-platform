import asyncio
import json
import os
import random
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient
from azure.eventhub.exceptions import EventHubError
import sys
from pathlib import Path

# Find the shared Spark setup in phase1_lakehouse
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase1_lakehouse"))
from spark_session import get_spark, adls_path

# Load the secrets from .env with account key 
load_dotenv()

#Event Hub connection settings
connection_string = os.getenv("event_hub_connection_string")
event_hub_name = os.getenv("event_hub_name", "event_hub_electronics_stream")

# Stream settings (seed = student id so it's a reproducible run)
seed = 2066721
events_per_sec = 10
max_events = 600
max_retries = 3

# Load silver product records once before the streaming starts
def load_records():
    spark = get_spark("bda-cw2-producer")
    df = (
        spark.read.format("delta").load(adls_path("silver", "electronics"))
        .select("product_id", "category", "secondary_metric", "target_label")
        .orderBy("product_id")
    )
    records = [row.asDict() for row in df.collect()]
    spark.stop()
    return records

# Event type weights (view, cart, purchase), based on real Purchase Intent
event_weights = {1: [60, 25, 15], 0: [80,15,5]}

# Build one 7-field event from one silver record
def build_event(record, index, rng, replay_start):
    event_type = rng.choices(
        ["view", "cart", "purchase"],
        weights = event_weights[int(record["target_label"])]
    )[0]
    latency_ms = max(50, int(rng.gauss(300, 80)))
    event_time = replay_start + timedelta(seconds=index / events_per_sec)

    return {
        "event_id": f"evnt-{index + 1:06d}",
        "product_id": record["product_id"],
        "category": record["category"],
        "event_type": event_type,
        "metric_value": (record["secondary_metric"] -3) / 2,
        "latency_ms": latency_ms,
        "event_timestamp": event_time.isoformat(),
    }

# Send one batch: fail = wait and retry (waits 1s, then 2s)
async def send_with_retry(producer, event_batch):
    for attempt in range(1, max_retries + 1):
        try:
            await producer.send_batch(event_batch)
            return True
        except EventHubError as error:
            print(f"Send failed (attempt {attempt}/{max_retries}): {error}")
            if attempt < max_retries:
                await asyncio.sleep(2 ** (attempt - 1))
    return False

# Main stream: setup, thend send events_per_sec events each second
async def run():
    if not connection_string:
        raise ValueError("Missing event_hub_connection_string in .env")

    # Load Silver, then shuffle with the seed (personal + repeatable order)
    records = load_records()
    rng = random.Random(seed)
    rng.shuffle(records)

    # Record replay start and label the stream as simulated
    replay_start = datetime.now(timezone.utc)
    print(f"SIMULATED electronics events | seed = {seed}")
    print(f"Replay start (UTC): {replay_start.isoformat()}")
    print(f"Loaded {len(records)} Silver records | target: {max_events} events at {events_per_sec}/sec")

    producer = EventHubProducerClient.from_connection_string(
        conn_str=connection_string,
        eventhub_name=event_hub_name
    )

    sent = 0
    failed = 0

    # Open connection and stream one batch per second
    async with producer:
        try:
            for start in range(0, max_events, events_per_sec):
                event_batch = await producer.create_batch()
                for index in range(start, start + events_per_sec):
                    record = records[index % len(records)]
                    event = EventData(json.dumps(build_event(record, index, rng, replay_start)))
                    event.properties = {"origin": "simulated"}
                    event_batch.add(event)

                if await send_with_retry(producer, event_batch):
                    sent += len(event_batch)
                else:
                    failed += len(event_batch)
                print(f"Batch {start // events_per_sec + 1:03d} | sent: {sent} | failed: {failed}")
                await asyncio.sleep(1)
        finally:
            # Summary always prints regardless of an error or finished runtime
            print(f"Stream stopped | sent: {sent} | failed: {failed} | replay start: {replay_start.isoformat()}")

# Start the stream: Ctrl+C stops it cleanly
if __name__    == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("Stopped by manual intervention by the user (Ctrl + C)")     