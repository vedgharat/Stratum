"""Download public NYC TLC and Open-Meteo datasets or generate explicit offline fixtures."""

from __future__ import annotations

import argparse
import csv
import json
from calendar import monthrange
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

import requests

TLC_ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
TLC_TRIP_URL_TEMPLATE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


@contextmanager
def _staged_path(dest: Path) -> Iterator[Path]:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent, prefix=f".{dest.name}.") as temp_dir:
        staged = Path(temp_dir) / dest.name
        yield staged
        staged.replace(dest)


def _is_complete_parquet(path: Path) -> bool:
    if not path.is_file() or path.stat().st_size < 12:
        return False
    with path.open("rb") as source:
        header = source.read(4)
        source.seek(-4, 2)
        return header == b"PAR1" and source.read(4) == b"PAR1"


def _download_file(url: str, dest: Path, timeout: int = 120) -> None:
    with requests.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        with _staged_path(dest) as staged:
            with staged.open("wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 256):
                    if chunk:
                        f.write(chunk)
            if dest.suffix == ".parquet" and not _is_complete_parquet(staged):
                raise ValueError(f"Incomplete or invalid Parquet download from {url}")


def _write_json(dest: Path, payload: object) -> None:
    with _staged_path(dest) as staged:
        staged.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def write_reference_dimensions(raw_dir: Path) -> None:
    """Write deterministic NYC TLC lookup dimensions for payment methods and rate codes."""
    raw_dir.mkdir(parents=True, exist_ok=True)

    payment_methods = [
        {"payment_type_id": 1, "payment_method_name": "Credit card", "is_electronic": True},
        {"payment_type_id": 2, "payment_method_name": "Cash", "is_electronic": False},
        {"payment_type_id": 3, "payment_method_name": "No charge", "is_electronic": False},
        {"payment_type_id": 4, "payment_method_name": "Dispute", "is_electronic": False},
        {"payment_type_id": 5, "payment_method_name": "Unknown", "is_electronic": False},
        {"payment_type_id": 6, "payment_method_name": "Voided trip", "is_electronic": False},
    ]
    _write_json(raw_dir / "payment_methods.json", payment_methods)

    rate_codes = [
        {"rate_code_id": 1, "rate_code_name": "Standard rate"},
        {"rate_code_id": 2, "rate_code_name": "JFK"},
        {"rate_code_id": 3, "rate_code_name": "Newark"},
        {"rate_code_id": 4, "rate_code_name": "Nassau or Westchester"},
        {"rate_code_id": 5, "rate_code_name": "Negotiated fare"},
        {"rate_code_id": 6, "rate_code_name": "Group ride"},
        {"rate_code_id": 99, "rate_code_name": "Null/Unknown"},
    ]
    _write_json(raw_dir / "rate_codes.json", rate_codes)


def write_fallback_zones(dest: Path) -> None:
    from ingestion.generators.taxi_generator import ZONE_IDS

    rows = [
        ("1", "EWR", "Newark Airport", "EWR"),
        ("4", "Manhattan", "Alphabet City", "Yellow Zone"),
        ("48", "Manhattan", "Clinton East", "Yellow Zone"),
        ("68", "Manhattan", "East Chelsea", "Yellow Zone"),
        ("79", "Manhattan", "East Village", "Yellow Zone"),
        ("100", "Manhattan", "Garment District", "Yellow Zone"),
        ("132", "Queens", "JFK Airport", "Airports"),
        ("138", "Queens", "LaGuardia Airport", "Airports"),
        ("140", "Manhattan", "Lenox Hill East", "Yellow Zone"),
        ("161", "Manhattan", "Midtown Center", "Yellow Zone"),
        ("162", "Manhattan", "Midtown East", "Yellow Zone"),
        ("163", "Manhattan", "Midtown North", "Yellow Zone"),
        ("164", "Manhattan", "Midtown South", "Yellow Zone"),
        ("186", "Manhattan", "Penn Station/Madison Sq West", "Yellow Zone"),
        ("230", "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
        ("231", "Manhattan", "TriBeCa/Civic Center", "Yellow Zone"),
        ("234", "Manhattan", "Union Sq", "Yellow Zone"),
        ("236", "Manhattan", "Upper East Side North", "Yellow Zone"),
        ("237", "Manhattan", "Upper East Side South", "Yellow Zone"),
        ("238", "Manhattan", "Upper West Side North", "Yellow Zone"),
        ("239", "Manhattan", "Upper West Side South", "Yellow Zone"),
        ("261", "Manhattan", "World Trade Center", "Yellow Zone"),
    ]
    known_zones = {int(row[0]) for row in rows}
    rows.extend(
        (str(zone), "Synthetic", f"Synthetic zone {zone}", "Synthetic")
        for zone in ZONE_IDS
        if zone not in known_zones
    )
    with _staged_path(dest) as staged:
        with staged.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
            writer.writerows(sorted(rows, key=lambda row: int(row[0])))


def fetch_weather(dest: Path, year: int, month: int) -> None:
    start_date = f"{year}-{month:02d}-01"
    end_date = f"{year}-{month:02d}-{monthrange(year, month)[1]:02d}"
    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,rain,snowfall,wind_speed_10m",
        "timezone": "UTC",
    }
    with requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=30) as resp:
        resp.raise_for_status()
        _write_json(dest, resp.json())


def write_synthetic_weather(dest: Path, year: int, month: int) -> None:
    start = datetime(year, month, 1, tzinfo=timezone.utc)
    hours = range(24 * monthrange(year, month)[1])
    rainfall = [0.4 if hour % 19 == 0 else 0.0 for hour in hours]
    _write_json(
        dest,
        {
            "latitude": 40.71,
            "longitude": -74.01,
            "timezone": "UTC",
            "hourly": {
                "time": [(start + timedelta(hours=hour)).strftime("%Y-%m-%dT%H:%M") for hour in hours],
                "temperature_2m": [round(2.0 + 4.0 * ((hour % 24) / 24.0), 1) for hour in hours],
                "precipitation": rainfall,
                "rain": rainfall,
                "snowfall": [0.0 for _ in hours],
                "wind_speed_10m": [round(10.0 + (hour % 7) * 1.5, 1) for hour in hours],
            },
        },
    )


def write_synthetic_trips(dest: Path, year: int, month: int, count: int) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from ingestion.generators.taxi_generator import generate_taxi_trip_records

    records = generate_taxi_trip_records(
        count=count,
        start_time=datetime(year, month, 1, 8, tzinfo=timezone.utc),
        duplicate_rate=0.0,
        malformed_rate=0.0,
        late_rate=0.0,
    )
    first_batch = pa.Table.from_pylist(list(islice(records, 10_000)))
    with _staged_path(dest) as staged:
        with pq.ParquetWriter(staged, first_batch.schema) as writer:
            writer.write_table(first_batch)
            while batch := list(islice(records, 10_000)):
                writer.write_table(pa.Table.from_pylist(batch, schema=first_batch.schema))


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch public taxi and weather data or generate offline fixtures.")
    parser.add_argument("--raw-dir", help="Destination directory (default: data/raw or data/raw/synthetic)")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=1)
    parser.add_argument("--synthetic", action="store_true", help="Create deterministic fixtures without network access")
    parser.add_argument("--rows", type=int, default=10_000, help="Number of synthetic taxi trips")
    parser.add_argument("--skip-trips", action="store_true", help="Skip trip data")
    args = parser.parse_args()

    try:
        datetime(args.year, args.month, 1)
    except ValueError as exc:
        parser.error(str(exc))
    if args.rows < 1:
        parser.error("--rows must be at least 1")

    raw_dir = Path(args.raw_dir or ("data/raw/synthetic" if args.synthetic else "data/raw"))
    zones_path = raw_dir / "taxi_zone_lookup.csv"
    if args.synthetic:
        if not args.skip_trips:
            trips_path = raw_dir / f"synthetic_yellow_tripdata_{args.year}-{args.month:02d}.parquet"
            write_synthetic_trips(trips_path, args.year, args.month, args.rows)
        weather_path = raw_dir / f"synthetic_nyc_weather_{args.year}_{args.month:02d}.json"
        write_synthetic_weather(weather_path, args.year, args.month)
        write_fallback_zones(zones_path)
        write_reference_dimensions(raw_dir)
        print(f"Created synthetic offline fixtures in {raw_dir}")
        return

    try:
        print(f"Downloading Taxi Zone Lookup from {TLC_ZONE_URL}...")
        _download_file(TLC_ZONE_URL, zones_path, timeout=30)
        if not args.skip_trips:
            trips_url = TLC_TRIP_URL_TEMPLATE.format(year=args.year, month=args.month)
            trips_path = raw_dir / f"yellow_tripdata_{args.year}-{args.month:02d}.parquet"
            if not _is_complete_parquet(trips_path):
                print(f"Downloading NYC TLC trips from {trips_url}...")
                _download_file(trips_url, trips_path, timeout=180)
            print(f"NYC TLC trips at {trips_path} ({trips_path.stat().st_size / (1024 * 1024):.2f} MiB)")

        print("Downloading NYC historical hourly weather from Open-Meteo...")
        weather_path = raw_dir / f"nyc_weather_{args.year}_{args.month:02d}.json"
        fetch_weather(weather_path, args.year, args.month)
    except (requests.RequestException, OSError, ValueError) as exc:
        parser.exit(1, f"Public data download failed: {exc}\n")
    write_reference_dimensions(raw_dir)
    print(f"Saved public datasets in {raw_dir}")


if __name__ == "__main__":
    main()
