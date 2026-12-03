import csv
from collections import Counter
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

from inspect_observed_events import read_event_records
from deduplicate_events import deduplicate_observed_events
from service_calendar import load_active_service_ids

from datetime import datetime, timezone
from gtfs_time import parse_gtfs_datetime

from parquet_writer import write_observed_events

archive_path = Path(
    "data/bronze/sl/gtfs_static/2026-08-26.zip"
)

service_date = "20260826"

active_services = load_active_service_ids(
    archive_path,
    service_date,
)

print("Active service IDs:", len(active_services))

files = sorted(Path("data/temp/sample").rglob("*.pb"))[:10]

if not files:
    raise FileNotFoundError("No protobuf files found")

records, _ = deduplicate_observed_events(
    read_event_records(files)
)

target_trip_ids = {
    record["trip_id"] for record in records
}

target_stop_keys = {
    (record["trip_id"], record["stop_sequence"])
    for record in records
}

trips = {}
stop_times = {}

with ZipFile(archive_path) as archive:

    with archive.open("trips.txt") as file:
        reader = csv.DictReader(
            TextIOWrapper(file, encoding="utf-8-sig")
        )

        for row in reader:
            if row["trip_id"] in target_trip_ids:
                trips[row["trip_id"]] = row

    with archive.open("stop_times.txt") as file:
        reader = csv.DictReader(
            TextIOWrapper(file, encoding="utf-8-sig")
        )

        for row in reader:
            key = (
                row["trip_id"],
                int(row["stop_sequence"]),
            )

            if key in target_stop_keys:
                stop_times[key] = row


matched_records = []
stats = Counter()

for record in records:

    if record["service_date"] != service_date:
        stats["different_service_date"] += 1
        continue

    trip = trips.get(record["trip_id"])

    if trip is None:
        stats["trip_not_found"] += 1
        continue

    if trip["service_id"] not in active_services:
            stats["inactive_service"] += 1
            continue

    stop_key = (
        record["trip_id"],
        record["stop_sequence"],
    )

    scheduled_stop = stop_times.get(stop_key)

    if scheduled_stop is None:
        stats["stop_sequence_not_found"] += 1
        continue

    if record["stop_id"] != scheduled_stop["stop_id"]:
        stats["stop_id_mismatch"] += 1
        continue

    scheduled_time = scheduled_stop[
        f"{record['event_type']}_time"
    ]

    if not scheduled_time:
        stats["missing_scheduled_time"] += 1
        continue

    enriched_record = {
        **record,
        "route_id": trip["route_id"],
        "service_id": trip["service_id"],
        "direction_id": trip["direction_id"],
        "scheduled_time": scheduled_time,
    }

    matched_records.append(enriched_record)
    stats["matched"] += 1


print("Observed events:", len(records))
print("Distinct requested trips:", len(target_trip_ids))
print("Static trips found:", len(trips))
print("Static stop entries found:", len(stop_times))

print("\nMatching results:")

for name, count in sorted(stats.items()):
    print(f"{name}: {count}")

print("Unmatched events:", len(records) - len(matched_records))

if records:
    match_rate = len(matched_records) / len(records) * 100
    print(f"Match rate: {match_rate:.2f}%")

if matched_records:
    print("\nSample enriched record:")
    print(matched_records[0])




delay_stats = Counter()
delay_differences = Counter()
mismatched_records = []

for record in matched_records:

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

    record["scheduled_timestamp"] = int(scheduled.timestamp())
    record["calculated_delay_seconds"] = calculated_delay

    if reported_delay is None:
        delay_stats["missing_reported_delay"] += 1
        record["delay_difference_seconds"] = None
        continue

    difference = calculated_delay - reported_delay

    record["delay_difference_seconds"] = difference

    delay_differences[difference] += 1

    if difference == 0:
        delay_stats["matching_delays"] += 1
    else:
        delay_stats["mismatching_delays"] += 1
        mismatched_records.append(record)


print("\nDelay validation results:")

print("Total events:", len(matched_records))
print("Matching delays:", delay_stats["matching_delays"])
print("Mismatching delays:", delay_stats["mismatching_delays"])
print("Missing reported delays:", delay_stats["missing_reported_delay"])

print("\nMost common delay differences:")

for difference, count in delay_differences.most_common(10):
    print(f"{difference:+d} seconds: {count} events")

if mismatched_records:
    print("\nSample mismatching records:")

    for record in mismatched_records[:5]:
        print(record)

if matched_records:
    print("\nSample validated record:")
    print(matched_records[0])



destination = Path(
    "data/silver/sl/observed_stop_events_sample/2026-08-26.parquet"
)

rows_written = write_observed_events(
    matched_records,
    destination,
)

print("\nSilver dataset created:")
print("Path:", destination)
print("Rows written:", rows_written)
print("File size (bytes):", destination.stat().st_size)