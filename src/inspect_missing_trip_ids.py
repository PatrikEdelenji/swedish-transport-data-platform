
from pathlib import Path
from collections import Counter

from google.transit import gtfs_realtime_pb2
from normalize_trip_updates import normalize_trip_update


sample_dir = Path("data/temp/sample")
files = sorted(sample_dir.rglob("*.pb"))[:10]

if not files:
    raise FileNotFoundError("No protobuf files found")

affected_updates = 0
affected_events = 0

descriptors = Counter()

for file_path in files:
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

        update = entity.trip_update

        if update.trip.trip_id:
            continue

        records = normalize_trip_update(
            update,
            feed_timestamp,
        )

        observed = [
            record for record in records
            if record["is_observed"]
        ]

        if not observed:
            continue

        affected_updates += 1
        affected_events += len(observed)

        descriptor = str(update.trip).strip()
        descriptors[descriptor] += 1

print("Snapshots processed:", len(files))
print("Affected TripUpdates:", affected_updates)
print("Affected observed events:", affected_events)
print("Distinct trip descriptors:", len(descriptors))

for descriptor, count in descriptors.items():
    print("\nTrip descriptor:")
    print(descriptor)
    print("Occurrences:", count)
