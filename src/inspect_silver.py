
from pathlib import Path

import duckdb


file_path = Path(
    "data/silver/sl/observed_stop_events_sample/2026-08-26.parquet"
)

if not file_path.exists():
    raise FileNotFoundError(file_path)


with duckdb.connect(":memory:") as connection:

    # Create a view over the Parquet file
    connection.read_parquet(str(file_path)).create_view(
        "observed_stop_events"
    )

    # Inspect the dataset schema
    schema = connection.execute("""
        DESCRIBE observed_stop_events
    """).fetchall()

    print("Silver dataset schema:\n")

    for column in schema:
        print(f"{column[0]:30} {column[1]}")

    # Validate the stored records
    result = connection.execute("""
        SELECT
            COUNT(*) AS total_records,

            COUNT(DISTINCT (
                trip_id,
                service_date,
                stop_sequence,
                stop_id,
                event_type
            )) AS distinct_events,

            COUNT(*) FILTER (
                WHERE is_observed IS DISTINCT FROM TRUE
            ) AS unconfirmed_events,

            COUNT(*) FILTER (
                WHERE event_time IS NULL
                   OR scheduled_timestamp IS NULL
            ) AS missing_timestamps,

            COUNT(*) FILTER (
                WHERE delay_seconds IS DISTINCT FROM
                      calculated_delay_seconds
            ) AS mismatching_delays

        FROM observed_stop_events
    """)

    columns = [column[0] for column in result.description]
    values = result.fetchone()

    print("\nSilver dataset validation:\n")

    for name, value in zip(columns, values):
        print(f"{name}: {value}")
