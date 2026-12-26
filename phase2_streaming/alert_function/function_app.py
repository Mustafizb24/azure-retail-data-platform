import json
import logging

import azure.functions as func

app = func.FunctionApp()

# Coursework threshold: below 0 = customers unhappy (0 = neutral on the -1 to 1 scale)
alert_threshold = 0.0

# Runs whenever ASA writes or updates a window file in the streaming container
@app.blob_trigger(
    arg_name="blob",
    path="streaming/electronics-windows/{name}",
    connection="StreamingStorage"
)

def check_windows(blob: func.InputStream):
    lines = blob.read().decode("utf-8").splitlines()
    logging.info(f"FILE_RECEIVED  | file = {blob.name}  | lines={len(lines)}")

    # Check each window row; alert when average satisfaction is below the threshold (0)
    for line in lines:
        if not line.strip():
            continue
        try:
            window = json.loads(line)
        except json.JSONDecodeError:
            logging.error(f"BAD_LINE | file = {blob.name} | line={line[:100]}")
            continue

        category = window.get("category")
        window_time = window.get("WindowTime")
        avg = window.get("AvgMetricValue")
        volume = window.get("EventVolume")
        max_latency = window.get("MaxLatencyMs")

        if avg is not None and avg < alert_threshold:
            logging.warning(
                f"LOW_SATISFACTION_ALERT | category = {category} | window = {window_time} |"
                f"avg = {avg:.3f} | volume = {volume} | threshold = {alert_threshold}"
            )
        else:
            logging.info(
                f"WINDOW_OK | category = {category} | window = {window_time} |"
                f"avg = {avg} | volume = {volume} | max_latency_ms = {max_latency}"
            )