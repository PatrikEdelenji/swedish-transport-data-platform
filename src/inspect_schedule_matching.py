from delay_validation import validate_delays

from pathlib import Path


from schedule_matching import match_observed_events
from snapshot_reader import read_event_records
from deduplicate_events import deduplicate_observed_events
from service_calendar import load_active_service_ids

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


matched_records, stats, metadata = match_observed_events(
    records,
    archive_path,
    service_date,
    active_services,
)

print("Observed events:", len(records))

for name, value in metadata.items():
    print(f"{name}: {value}")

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


delay_stats, delay_differences, mismatched_records = (
    validate_delays(matched_records)
)

print("\nDelay validation results:")

print("Total events:", len(matched_records))
print("Matching delays:", delay_stats["matching_delays"])
print("Mismatching delays:", delay_stats["mismatching_delays"])
print(
    "Missing reported delays:",
    delay_stats["missing_reported_delay"],
)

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