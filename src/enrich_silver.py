
import csv
from io import TextIOWrapper
from pathlib import Path
from zipfile import ZipFile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def load_metadata(archive, filename, columns):
    records = []
    seen_keys = set()

    with archive.open(filename) as file:
        reader = csv.DictReader(
            TextIOWrapper(file, encoding="utf-8-sig")
        )

        for row in reader:
            key = row[columns[0]]

            if not key:
                raise ValueError(f"Missing identifier in {filename}")

            if key in seen_keys:
                raise ValueError(
                    f"Duplicate identifier in {filename}: {key}"
                )

            seen_keys.add(key)

            records.append({
                column: row[column] or None
                for column in columns
            })

    schema = pa.schema([
        (column, pa.string())
        for column in columns
    ])

    return pa.Table.from_pylist(records, schema=schema)


def main():
    archive_path = Path(
        "data/bronze/sl/gtfs_static/2026-08-26.zip"
    )

    silver_path = Path(
        "data/silver/sl/observed_stop_events_sample/2026-08-26.parquet"
    )

    destination = Path(
        "data/silver/sl/enriched_stop_events_sample/2026-08-26.parquet"
    )

    with ZipFile(archive_path) as archive:
        routes = load_metadata(
            archive,
            "routes.txt",
            [
                "route_id",
                "route_short_name",
                "route_long_name",
                "route_type",
            ],
        )

        stops = load_metadata(
            archive,
            "stops.txt",
            [
                "stop_id",
                "stop_name",
            ],
        )

    print("Routes loaded:", routes.num_rows)
    print("Stops loaded:", stops.num_rows)

    with duckdb.connect(":memory:") as connection:

        connection.register("routes", routes)
        connection.register("stops", stops)

        connection.read_parquet(str(silver_path)).create_view(
            "events"
        )

        enriched = connection.execute("""
            SELECT
                e.*,
                r.route_short_name,
                r.route_long_name,
                r.route_type,
                s.stop_name,
                r.route_id IS NOT NULL AS route_metadata_found,
                s.stop_id IS NOT NULL AS stop_metadata_found

            FROM events AS e

            LEFT JOIN routes AS r
                ON e.route_id = r.route_id

            LEFT JOIN stops AS s
                ON e.stop_id = s.stop_id
        """).fetch_arrow_table()

    # Verify that enrichment preserved the row count
    original_count = pq.ParquetFile(
        silver_path
    ).metadata.num_rows

    if enriched.num_rows != original_count:
        raise RuntimeError("Enrichment changed the row count")

    destination.parent.mkdir(parents=True, exist_ok=True)

    pq.write_table(
        enriched,
        destination,
        compression="zstd",
    )

    print("\nEnrichment results:")
    print("Original records:", original_count)
    print("Enriched records:", enriched.num_rows)

    print(
        "Missing route metadata:",
        enriched["route_metadata_found"].to_pylist().count(False),
    )

    print(
        "Missing stop metadata:",
        enriched["stop_metadata_found"].to_pylist().count(False),
    )

    print("\nSample enriched records:")

    for record in enriched.select([
        "route_short_name",
        "route_type",
        "stop_name",
        "event_type",
        "calculated_delay_seconds",
    ]).slice(0, 5).to_pylist():
        print(record)

    print("\nDataset saved:", destination)
    print("File size (bytes):", destination.stat().st_size)


if __name__ == "__main__":
    main()
