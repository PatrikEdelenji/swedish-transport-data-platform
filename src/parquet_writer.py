
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


EVENT_SCHEMA = pa.schema([
    ("trip_id", pa.string()),
    ("service_date", pa.date32()),
    ("stop_id", pa.string()),
    ("stop_sequence", pa.int32()),
    ("event_type", pa.string()),
    ("event_time", pa.timestamp("s", tz="UTC")),
    ("delay_seconds", pa.int32()),
    ("uncertainty", pa.int32()),
    ("is_observed", pa.bool_()),
    ("feed_timestamp", pa.timestamp("s", tz="UTC")),
    ("trip_update_timestamp", pa.timestamp("s", tz="UTC")),
    ("route_id", pa.string()),
    ("service_id", pa.string()),
    ("direction_id", pa.string()),
    ("scheduled_time", pa.string()),
    ("scheduled_timestamp", pa.timestamp("s", tz="UTC")),
    ("calculated_delay_seconds", pa.int32()),
    ("delay_difference_seconds", pa.int32()),
])


def write_observed_events(records, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)

    prepared_records = []

    timestamp_fields = (
        "event_time",
        "feed_timestamp",
        "trip_update_timestamp",
        "scheduled_timestamp",
    )

    for record in records:
        prepared = record.copy()

        prepared["service_date"] = datetime.strptime(
            record["service_date"], "%Y%m%d"
        ).date()

        for field in timestamp_fields:
            value = prepared[field]

            if value is not None:
                prepared[field] = datetime.fromtimestamp(
                    value, tz=timezone.utc
                )

        prepared_records.append(prepared)

    table = pa.Table.from_pylist(
        prepared_records,
        schema=EVENT_SCHEMA,
    )

    pq.write_table(
        table,
        destination,
        compression="zstd",
    )

    return table.num_rows
