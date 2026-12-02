"""Fetch public NYC TLC, Taxi Zone Lookup, and Open-Meteo Weather datasets (with deterministic offline fallback)."""

from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

TLC_ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
TLC_TRIP_URL_TEMPLATE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


def _download_file(url: str, dest: Path, timeout: int = 120) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        with dest.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 256):
                if chunk:
                    f.write(chunk)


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
    (raw_dir / "payment_methods.json").write_text(json.dumps(payment_methods, indent=2), encoding="utf-8")

    rate_codes = [
        {"rate_code_id": 1, "rate_code_name": "Standard rate"},
        {"rate_code_id": 2, "rate_code_name": "JFK"},
        {"rate_code_id": 3, "rate_code_name": "Newark"},
        {"rate_code_id": 4, "rate_code_name": "Nassau or Westchester"},
        {"rate_code_id": 5, "rate_code_name": "Negotiated fare"},
        {"rate_code_id": 6, "rate_code_name": "Group ride"},
        {"rate_code_id": 99, "rate_code_name": "Null/Unknown"},
    ]
    (raw_dir / "rate_codes.json").write_text(json.dumps(rate_codes, indent=2), encoding="utf-8")


def write_fallback_zones(dest: Path) -> None:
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
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        w.writerows(rows)


def fetch_weather(dest: Path, year: int, month: int) -> None:
    start_date = f"{year}-{month:02d}-01"
    # Last day of month safely via next month - 1 day
    next_month = datetime(year + (1 if month == 12 else 0), 1 if month == 12 else month + 1, 1)
    end_date = (next_month - timedelta(days=1)).strftime("%Y-%m-%d")
    params = {
        "latitude": 40.7128,
        "longitude": -74.0060,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,rain,snowfall,wind_speed_10m",
        "timezone": "UTC",
    }
    resp = requests.get(OPEN_METEO_ARCHIVE_URL, params=params, timeout=30)
    resp.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(resp.json(), indent=2), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch NYC TLC and weather datasets.")
    parser.add_argument("--raw-dir", default="data/raw", help="Destination raw directory")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--month", type=int, default=1)
    parser.add_argument("--skip-trips", action="store_true", help="Skip downloading large monthly TLC parquet")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    write_reference_dimensions(raw_dir)

    zones_path = raw_dir / "taxi_zone_lookup.csv"
    try:
        print(f"Downloading Taxi Zone Lookup from {TLC_ZONE_URL}...")
        _download_file(TLC_ZONE_URL, zones_path, timeout=30)
        print(f"Saved {zones_path}")
    except Exception as exc:
        print(f"Warning: zone download failed ({exc}); writing offline fallback zones.")
        write_fallback_zones(zones_path)

    weather_path = raw_dir / f"nyc_weather_{args.year}_{args.month:02d}.json"
    try:
        print("Downloading NYC historical hourly weather from Open-Meteo...")
        fetch_weather(weather_path, args.year, args.month)
        print(f"Saved {weather_path}")
    except Exception as exc:
        print(f"Warning: weather download failed ({exc}); generating synthetic hourly weather.")
        base = datetime(args.year, args.month, 1, tzinfo=timezone.utc)
        hours = [(base + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in range(24 * 31)]
        synthetic_wx = {
            "latitude": 40.71,
            "longitude": -74.01,
            "hourly": {
                "time": hours,
                "temperature_2m": [round(2.0 + 4.0 * ((h % 24) / 24.0), 1) for h in range(len(hours))],
                "precipitation": [0.4 if h % 19 == 0 else 0.0 for h in range(len(hours))],
                "rain": [0.4 if h % 19 == 0 else 0.0 for h in range(len(hours))],
                "snowfall": [0.0 for _ in hours],
                "wind_speed_10m": [round(10.0 + (h % 7) * 1.5, 1) for h in range(len(hours))],
            },
        }
        weather_path.write_text(json.dumps(synthetic_wx, indent=2), encoding="utf-8")

    if not args.skip_trips:
        trips_url = TLC_TRIP_URL_TEMPLATE.format(year=args.year, month=args.month)
        trips_path = raw_dir / f"yellow_tripdata_{args.year}-{args.month:02d}.parquet"
        if not trips_path.exists():
            print(f"Downloading NYC TLC trips from {trips_url}...")
            _download_file(trips_url, trips_path, timeout=180)
            print(f"Saved {trips_path} ({trips_path.stat().st_size / (1024 * 1024):.2f} MiB)")
        else:
            print(f"Already exists: {trips_path}")


if __name__ == "__main__":
    main()
