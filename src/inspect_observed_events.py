
from pathlib import Path

from google.transit import gtfs_realtime_pb2

from normalize_trip_updates import normalize_trip_update
from deduplicate_events import deduplicate_observed_events


def read_event_records(files):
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

            yield from normalize_trip_update(
                entity.trip_update,
                feed_timestamp,
            )


def main():
    sample_dir = Path("data/temp/sample")
    files = sorted(sample_dir.rglob("*.pb"))[:10]

    if not files:
        raise FileNotFoundError("No protobuf files found")

    records, stats = deduplicate_observed_events(
        read_event_records(files)
    )

    print("Snapshots processed:", len(files))

    for name, value in stats.items():
        print(f"{name}: {value}")

    if records:
        print("\nSample deduplicated record:")
        print(records[0])


if __name__ == "__main__":
    main()
