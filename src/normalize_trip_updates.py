def normalize_trip_update(update, feed_timestamp):
    """
    Convert one GTFS-Realtime TripUpdate into flat event records.

    Each record represents an arrival or departure at a stop.
    """
    records = []

    for stop in update.stop_time_update:
        for event_type in ("arrival", "departure"):

            if not stop.HasField(event_type):
                continue

            event = getattr(stop, event_type)

            uncertainty = (
                event.uncertainty
                if event.HasField("uncertainty")
                else None
            )

            record = {
                "trip_id": update.trip.trip_id,
                "service_date": update.trip.start_date,
                "stop_id": (
                    stop.stop_id
                    if stop.HasField("stop_id")
                    else None
                ),
                "stop_sequence": (
                    stop.stop_sequence
                    if stop.HasField("stop_sequence")
                    else None
                ),
                "event_type": event_type,
                "event_time": (
                    event.time
                    if event.HasField("time")
                    else None
                ),
                "delay_seconds": (
                    event.delay
                    if event.HasField("delay")
                    else None
                ),
                "uncertainty": uncertainty,
                "is_observed": uncertainty == 0,
                "feed_timestamp": feed_timestamp,
                "trip_update_timestamp": (
                    update.timestamp
                    if update.HasField("timestamp")
                    else None
                ),
            }

            records.append(record)

    return records
