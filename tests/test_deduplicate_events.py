from src.deduplicate_events import deduplicate_observed_events


def make_record(**overrides):
    record = {
        "trip_id": "12345",
        "service_date": "20260826",
        "stop_id": "stop_1",
        "stop_sequence": 19,
        "event_type": "arrival",
        "event_time": 1000,
        "delay_seconds": 120,
        "uncertainty": 0,
        "is_observed": True,
        "feed_timestamp": 1100,
        "trip_update_timestamp": 1090,
    }

    record.update(overrides)

    return record



def test_repeated_observations():
    first = make_record()
    second = make_record(
        feed_timestamp=1200,
        trip_update_timestamp=1190,
    )

    records, stats = deduplicate_observed_events([first, second])

    assert len(records) == 1
    assert records[0] == second
    assert stats["repeated_observations"] == 1
    assert stats["conflicting_observed_timestamps"] == 0


def test_conflicting_observations():
    first = make_record()
    corrected = make_record(
        event_time=1030,
        delay_seconds=150,
        feed_timestamp=1200,
        trip_update_timestamp=1190,
    )

    records, stats = deduplicate_observed_events([first, corrected])

    assert len(records) == 1
    assert records[0] == corrected
    assert stats["conflicting_observed_timestamps"] == 1


def test_later_prediction_does_not_replace_observation():
    observed = make_record()
    predicted = make_record(
        event_time=1050,
        delay_seconds=170,
        uncertainty=None,
        is_observed=False,
        feed_timestamp=1200,
        trip_update_timestamp=1190,
    )

    records, stats = deduplicate_observed_events([observed, predicted])

    assert len(records) == 1
    assert records[0] == observed
    assert stats["unconfirmed_records"] == 1


def test_invalid_observations():
    missing_trip = make_record(trip_id="")
    missing_time = make_record(event_time=None)

    records, stats = deduplicate_observed_events(
        [missing_trip, missing_time]
    )

    assert records == []
    assert stats["invalid_observed_records"] == 2


def test_missing_trip_update_timestamp():
    first = make_record(
        trip_update_timestamp=None,
        feed_timestamp=1100,
    )

    second = make_record(
        trip_update_timestamp=None,
        feed_timestamp=1200,
    )

    records, stats = deduplicate_observed_events([second, first])

    assert len(records) == 1
    assert records[0] == second


def test_arrival_and_departure_are_distinct():
    arrival = make_record(event_type="arrival")
    departure = make_record(event_type="departure")

    records, stats = deduplicate_observed_events([arrival, departure])

    assert len(records) == 2
    assert stats["repeated_observations"] == 0
