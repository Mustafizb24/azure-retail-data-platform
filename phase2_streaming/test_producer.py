import random
from datetime import datetime, timezone

from producer import load_records, build_event, seed

# Build the first 5 events offline (nothing sent to Azure)
records = load_records()
rng = random.Random(seed)
rng.shuffle(records)
replay_start = datetime.now(timezone.utc)

events = [build_event(records[i], i, rng, replay_start) for i in range (5)]
for event in events:
    print(event)

# Checks
print("All have 7 fiields", all(len(e) == 7 for e in events))
print("metric_value within -1 to 1:", all(-1 <=e["metric_value"] <= 1 for e in events))