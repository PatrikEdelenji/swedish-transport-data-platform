
from pathlib import Path
from collections import Counter

from google.transit import gtfs_realtime_pb2
from normalize_trip_updates import normalize_trip_update


file_path = Path(
    "data/temp/sample/sl/TripUpdates/2026/08/26/23/"
    "sl-tripupdates-2026-08-26T23-58-42Z.pb"
)

# Read and parse the protobuf snapshot
feed = gtfs_realtime_pb2.FeedMessage()
feed.ParseFromString(file_path.read_bytes())

feed_timestamp = (
    feed.header.timestamp
    if feed.header.HasField("timestamp")
    else None
)

# Normalize every TripUpdate
records = []
trip_update_count = 0

for entity in feed.entity:
    if not entity.HasField("trip_update"):
        continue

    trip_update_count += 1

    records.extend(
        normalize_trip_update(
            entity.trip_update,
            feed_timestamp,
        )
    )

# Calculate basic statistics
event_types = Counter(
    record["event_type"] for record in records
)

observed_count = sum(
    record["is_observed"] for record in records
)

missing_uncertainty = sum(
    record["uncertainty"] is None for record in records
)

missing_delay = sum(
    record["delay_seconds"] is None for record in records
)

missing_time = sum(
    record["event_time"] is None for record in records
)

# Display results
print("TripUpdates:", trip_update_count)
print("Total event records:", len(records))
print("Event types:", dict(event_types))

print("\nData quality:")
print("Observed events:", observed_count)
print("Missing uncertainty:", missing_uncertainty)
print("Missing delay:", missing_delay)
print("Missing event time:", missing_time)
