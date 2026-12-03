from pathlib import Path

from snapshot_reader import read_event_records
from deduplicate_events import deduplicate_observed_events


def main():
    sample_dir = Path("data/temp/sample")
    files = sorted(sample_dir.rglob("*.pb"))[:10]

    if not files:
        raise FileNotFoundError("No protobuf files found")

    records, stats = deduplicate_observed_events(
        read_event_records(files)
    )

    print("Snapshots processed:", len(files))

    for name, value in stats.items():
        print(f"{name}: {value}")

    if records:
        print("\nSample deduplicated record:")
        print(records[0])


if __name__ == "__main__":
    main()
