import csv
from io import TextIOWrapper
from zipfile import ZipFile


def load_allowed_trip_ids(archive_path, route_type):
    """
    Return trip IDs belonging to the selected GTFS route type.
    """

    allowed_route_ids = set()
    allowed_trip_ids = set()

    with ZipFile(archive_path) as archive:

        with archive.open("routes.txt") as file:
            reader = csv.DictReader(
                TextIOWrapper(file, encoding="utf-8-sig")
            )

            for row in reader:
                if row["route_type"] == str(route_type):
                    allowed_route_ids.add(row["route_id"])

        if not allowed_route_ids:
            raise ValueError(
                f"No routes found for route type {route_type}"
            )

        with archive.open("trips.txt") as file:
            reader = csv.DictReader(
                TextIOWrapper(file, encoding="utf-8-sig")
            )

            for row in reader:
                if row["route_id"] in allowed_route_ids:
                    allowed_trip_ids.add(row["trip_id"])

    return allowed_trip_ids