from collections import defaultdict, Counter


def get_event_key(record):
    return (
        record["trip_id"],
        record["service_date"],
        record["stop_sequence"],
        record["stop_id"],
        record["event_type"],
    )


def record_rank(record):
    feed_timestamp = record["feed_timestamp"] or 0
    update_timestamp = record["trip_update_timestamp"]

    return (
        update_timestamp if update_timestamp is not None
        else feed_timestamp,
        feed_timestamp,
    )



def get_rejection_reasons(record):
    reasons = []

    required_fields = (
        "trip_id",
        "service_date",
        "stop_sequence",
        "stop_id",
        "event_type",
        "event_time",
    )

    for field in required_fields:
        value = record.get(field)

        if value is None or value == "":
            reasons.append(f"missing_{field}")

    return reasons


def is_valid_observation(record):
    return (
        record["is_observed"]
        and not get_rejection_reasons(record)
    )



def deduplicate_observed_events(records):
    observed_events = {}
    event_times = defaultdict(set)
    rejection_reasons = Counter()

    stats = {
        "total_records": 0,
        "observed_records": 0,
        "unconfirmed_records": 0,
        "invalid_observed_records": 0,
    }

    for record in records:
        stats["total_records"] += 1

        if not record["is_observed"]:
            stats["unconfirmed_records"] += 1
            continue

        stats["observed_records"] += 1

        reasons = get_rejection_reasons(record)

        if reasons:
            stats["invalid_observed_records"] += 1
            rejection_reasons.update(reasons)
            continue

        event_key = get_event_key(record)

        event_times[event_key].add(record["event_time"])

        existing = observed_events.get(event_key)

        if (
            existing is None
            or record_rank(record) > record_rank(existing)
        ):
            observed_events[event_key] = record

    stats["unique_observed_events"] = len(observed_events)

    stats["repeated_observations"] = (
        stats["observed_records"]
        - stats["invalid_observed_records"]
        - stats["unique_observed_events"]
    )

    stats["conflicting_observed_timestamps"] = sum(
        len(times) > 1
        for times in event_times.values()
    )
    
    stats["rejection_reasons"] = dict(rejection_reasons)
    return list(observed_events.values()), stats
