import csv
from datetime import datetime
from io import TextIOWrapper
from zipfile import ZipFile


def load_active_service_ids(archive_path, service_date):
    date = datetime.strptime(service_date, "%Y%m%d").date()
    weekday = date.strftime("%A").lower()

    active_services = set()

    with ZipFile(archive_path) as archive:

        with archive.open("calendar.txt") as file:
            reader = csv.DictReader(
                TextIOWrapper(file, encoding="utf-8-sig")
            )

            for row in reader:
                if (
                    row["start_date"]
                    <= service_date
                    <= row["end_date"]
                    and row[weekday] == "1"
                ):
                    active_services.add(row["service_id"])

        with archive.open("calendar_dates.txt") as file:
            reader = csv.DictReader(
                TextIOWrapper(file, encoding="utf-8-sig")
            )

            for row in reader:
                if row["date"] != service_date:
                    continue

                service_id = row["service_id"]

                if row["exception_type"] == "1":
                    active_services.add(service_id)

                elif row["exception_type"] == "2":
                    active_services.discard(service_id)

    return active_services