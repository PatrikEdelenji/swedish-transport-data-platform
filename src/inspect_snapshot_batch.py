
from collections import Counter
from pathlib import Path

from google.transit import gtfs_realtime_pb2
from normalize_trip_updates import normalize_trip_update


sample_dir = Path("data/temp/sample")

# Find available protobuf files
files = sorted(sample_dir.rglob("*.pb"))

if not files:
    raise FileNotFoundError("No protobuf files found in data/temp/sample")

# Process at most 10 snapshots
selected_files = files[:10]

event_counts = Counter()
total_records = 0

for file_path in selected_files:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(file_path.read_bytes())

    feed_timestamp = (
        feed.header.timestamp
        if feed.header.HasField("timestamp")
        else None
    )

    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        records = normalize_trip_update(
            entity.trip_update,
            feed_timestamp,
        )

        for record in records:
            # Provisional identity of a scheduled stop event
            event_key = (
                record["trip_id"],
                record["service_date"],
                record["stop_sequence"],
                record["stop_id"],
                record["event_type"],
            )

            event_counts[event_key] += 1
            total_records += 1


unique_events = len(event_counts)

repeated_records = total_records - unique_events

events_seen_multiple_times = sum(
    count > 1 for count in event_counts.values()
)

print("Snapshots processed:", len(selected_files))
print("Total event records:", total_records)
print("Distinct event keys:", unique_events)
print("Repeated records:", repeated_records)
print("Event keys seen multiple times:", events_seen_multiple_times)
