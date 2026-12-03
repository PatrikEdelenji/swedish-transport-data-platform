
from time import perf_counter

from google.transit import gtfs_realtime_pb2

from normalize_trip_updates import normalize_trip_update


def read_event_records(files, allowed_trip_ids=None):
    total_files = len(files)
    start = perf_counter()

    processed_trip_updates = 0
    skipped_trip_updates = 0

    for index, file_path in enumerate(files, start=1):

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

            # Skip trips outside the selected transport mode
            if allowed_trip_ids is not None:
                if update.trip.trip_id not in allowed_trip_ids:
                    skipped_trip_updates += 1
                    continue

            processed_trip_updates += 1

            yield from normalize_trip_update(
                update,
                feed_timestamp,
            )

        if index % 100 == 0 or index == total_files:
            elapsed = perf_counter() - start
            progress = index / total_files * 100

            print(
                f"Processed {index:,}/{total_files:,} snapshots "
                f"({progress:.1f}%) | "
                f"Elapsed: {elapsed:.1f}s",
                flush=True,
            )

    print("Processed trip updates:", processed_trip_updates)
    print("Skipped trip updates:", skipped_trip_updates)
