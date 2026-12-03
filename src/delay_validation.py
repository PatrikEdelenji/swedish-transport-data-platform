from collections import Counter
from datetime import datetime, timezone

if __package__:
    from .gtfs_time import parse_gtfs_datetime
else:
    from gtfs_time import parse_gtfs_datetime


def validate_delays(records):
    """
    Calculate delays, enrich records in place, and collect
    statistics comparing calculated and reported delays.
    """

    stats = Counter()
    differences = Counter()
    mismatched_records = []

    for record in records:

        scheduled = parse_gtfs_datetime(
            record["service_date"],
            record["scheduled_time"],
        ).astimezone(timezone.utc)

        observed = datetime.fromtimestamp(
            record["event_time"],
            tz=timezone.utc,
        )

        calculated_delay = int(
            (observed - scheduled).total_seconds()
        )

        reported_delay = record["delay_seconds"]

        record["scheduled_timestamp"] = int(
            scheduled.timestamp()
        )

        record["calculated_delay_seconds"] = calculated_delay

        if reported_delay is None:
            stats["missing_reported_delay"] += 1
            record["delay_difference_seconds"] = None
            continue

        difference = calculated_delay - reported_delay

        record["delay_difference_seconds"] = difference

        differences[difference] += 1

        if difference == 0:
            stats["matching_delays"] += 1
        else:
            stats["mismatching_delays"] += 1
            mismatched_records.append(record)

    return stats, differences, mismatched_records