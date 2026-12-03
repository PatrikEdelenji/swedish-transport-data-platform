import argparse
from datetime import date
from pathlib import Path
from time import perf_counter

from snapshot_reader import read_event_records
from deduplicate_events import deduplicate_observed_events
from service_calendar import load_active_service_ids
from schedule_matching import match_observed_events
from delay_validation import validate_delays
from parquet_writer import write_observed_events
from enrich_silver import enrich_silver


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"


def run_stage(name, function, *args):
    print(f"\n--- {name} ---")

    start = perf_counter()

    result = function(*args)

    elapsed = perf_counter() - start

    print(f"Execution time: {elapsed:.2f} seconds")

    return result


def run_pipeline(processing_date, limit=10):
    pipeline_start = perf_counter()

    service_date = processing_date.strftime("%Y%m%d")
    date_string = processing_date.isoformat()

    archive_path = (
        DATA_DIR / "bronze" / "sl" / "gtfs_static"
        / f"{date_string}.zip"
    )

    snapshot_dir = (
        DATA_DIR / "temp" / "sample" / "sl" / "TripUpdates"
        / processing_date.strftime("%Y")
        / processing_date.strftime("%m")
        / processing_date.strftime("%d")
    )

    output_dir = (
        DATA_DIR / "silver" / "sl"
        / "pipeline_sample" / date_string
    )

    silver_path = output_dir / "observed_stop_events.parquet"
    enriched_path = output_dir / "enriched_stop_events.parquet"

    if not archive_path.exists():
        raise FileNotFoundError(archive_path)

    files = sorted(snapshot_dir.rglob("*.pb"))

    if len(files) < limit:
        raise RuntimeError(
            f"Requested {limit} snapshots, "
            f"but only {len(files)} are available"
        )

    files = files[:limit]

    print("Starting SL Silver pipeline")
    print("Service date:", date_string)
    print("Snapshots selected:", len(files))

    records, dedup_stats = run_stage(
        "Normalize and deduplicate",
        deduplicate_observed_events,
        read_event_records(files),
    )

    print("Deduplication statistics:", dedup_stats)

    active_services = run_stage(
        "Load service calendar",
        load_active_service_ids,
        archive_path,
        service_date,
    )

    print("Active services:", len(active_services))

    matched_records, matching_stats, metadata = run_stage(
        "Match scheduled events",
        match_observed_events,
        records,
        archive_path,
        service_date,
        active_services,
    )

    print("Matching statistics:", dict(matching_stats))
    print("Matching metadata:", metadata)

    delay_stats, differences, mismatches = run_stage(
        "Validate delays",
        validate_delays,
        matched_records,
    )

    print("Delay statistics:", dict(delay_stats))
    print("Delay differences:", differences.most_common(5))

    rows_written = run_stage(
        "Write Silver Parquet",
        write_observed_events,
        matched_records,
        silver_path,
    )

    print("Rows written:", rows_written)

    enrichment_stats = run_stage(
        "Enrich Silver dataset",
        enrich_silver,
        archive_path,
        silver_path,
        enriched_path,
    )

    print("Enrichment statistics:", enrichment_stats)

    elapsed = perf_counter() - pipeline_start

    print("\n--- Pipeline completed ---")
    print("Snapshots processed:", len(files))
    print("Unique observations:", len(records))
    print("Matched observations:", len(matched_records))
    print("Delay mismatches:", len(mismatches))
    print("Final records:", enrichment_stats["enriched_records"])
    print("Final dataset:", enriched_path)
    print(f"Total execution time: {elapsed:.2f} seconds")


def main():
    parser = argparse.ArgumentParser(
        description="SL historical transport data pipeline"
    )

    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        required=True,
        help="Processing date in YYYY-MM-DD format",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Number of sample snapshots to process",
    )

    args = parser.parse_args()

    if args.limit <= 0:
        parser.error("--limit must be greater than zero")

    run_pipeline(args.date, args.limit)


if __name__ == "__main__":
    main()
