
from google.transit import gtfs_realtime_pb2

from src.normalize_trip_updates import normalize_trip_update


def test_observed_arrival():
    update = gtfs_realtime_pb2.TripUpdate()

    update.trip.trip_id = "12345"
    update.trip.start_date = "20260826"
    update.timestamp = 1787781452

    stop = update.stop_time_update.add()
    stop.stop_id = "stop_1"
    stop.stop_sequence = 19

    stop.arrival.time = 1787780963
    stop.arrival.delay = 5543
    stop.arrival.uncertainty = 0

    records = normalize_trip_update(update, 1787781502)

    assert len(records) == 1

    record = records[0]

    assert record["trip_id"] == "12345"
    assert record["service_date"] == "20260826"
    assert record["stop_id"] == "stop_1"
    assert record["stop_sequence"] == 19
    assert record["event_type"] == "arrival"
    assert record["delay_seconds"] == 5543
    assert record["uncertainty"] == 0
    assert record["is_observed"] is True
    assert record["feed_timestamp"] == 1787781502
    assert record["trip_update_timestamp"] == 1787781452


def test_missing_optional_fields():
    update = gtfs_realtime_pb2.TripUpdate()
    update.trip.trip_id = "12345"

    stop = update.stop_time_update.add()
    stop.departure.time = 1787781745

    records = normalize_trip_update(update, 1787781502)

    assert len(records) == 1

    record = records[0]

    assert record["event_type"] == "departure"
    assert record["stop_id"] is None
    assert record["stop_sequence"] is None
    assert record["delay_seconds"] is None
    assert record["uncertainty"] is None
    assert record["is_observed"] is False
    assert record["trip_update_timestamp"] is None


def test_no_stop_updates():
    update = gtfs_realtime_pb2.TripUpdate()
    update.trip.trip_id = "12345"

    records = normalize_trip_update(update, 1787781502)

    assert records == []
