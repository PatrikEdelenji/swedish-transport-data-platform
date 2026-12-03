from src.delay_validation import validate_delays


def make_record(**overrides):
    record = {
        "service_date": "20260826",
        "scheduled_time": "22:17:00",
        "event_time": 1787780963,
        "delay_seconds": 5543,
    }

    record.update(overrides)

    return record


def test_matching_delay():
    record = make_record()

    stats, differences, mismatches = validate_delays([record])

    assert record["calculated_delay_seconds"] == 5543
    assert record["delay_difference_seconds"] == 0
    assert record["scheduled_timestamp"] == 1787775420

    assert stats["matching_delays"] == 1
    assert differences[0] == 1
    assert mismatches == []


def test_mismatching_delay():
    record = make_record(delay_seconds=5500)

    stats, differences, mismatches = validate_delays([record])

    assert record["calculated_delay_seconds"] == 5543
    assert record["delay_difference_seconds"] == 43

    assert stats["mismatching_delays"] == 1
    assert differences[43] == 1
    assert len(mismatches) == 1


def test_missing_reported_delay():
    record = make_record(delay_seconds=None)

    stats, differences, mismatches = validate_delays([record])

    assert record["calculated_delay_seconds"] == 5543
    assert record["delay_difference_seconds"] is None

    assert stats["missing_reported_delay"] == 1
    assert not differences
    assert mismatches == []


def test_early_arrival():
    record = make_record(
        event_time=1787775360,
        delay_seconds=-60,
    )

    stats, differences, mismatches = validate_delays([record])

    assert record["calculated_delay_seconds"] == -60
    assert record["delay_difference_seconds"] == 0
    assert stats["matching_delays"] == 1
    assert mismatches == []