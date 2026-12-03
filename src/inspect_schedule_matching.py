import csv
from collections import Counter
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

from inspect_observed_events import read_event_records
from deduplicate_events import deduplicate_observed_events


archive_path = Path(
    "data/bronze/sl/gtfs_static/2026-08-26.zip"
)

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

    if record["service_date"] != "20260826":
        stats["different_service_date"] += 1
        continue

    trip = trips.get(record["trip_id"])

    if trip is None:
        stats["trip_not_found"] += 1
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
