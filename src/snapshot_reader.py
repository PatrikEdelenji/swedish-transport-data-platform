
from google.transit import gtfs_realtime_pb2

from normalize_trip_updates import normalize_trip_update


def read_event_records(files):
    """
    Read GTFS-Realtime snapshots and yield normalized
    arrival and departure event records.
    """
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
