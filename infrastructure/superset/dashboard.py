"""Produce a versioned Superset dashboard bundle from the known Gold table contract."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5
from zipfile import ZIP_DEFLATED, ZipFile

import yaml

VERSION = "1.0.0"


def identifier(name: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"https://stratum.local/superset/{name}"))


def dashboard_exists(export: Path) -> bool:
    if not export.is_file():
        return False
    with ZipFile(export) as bundle:
        return any(
            yaml.safe_load(bundle.read(name)).get("uuid") == identifier("dashboard")
            for name in bundle.namelist() if "/dashboards/" in name and name.endswith(".yaml")
        )


def main(path: str, existing: str | None = None) -> None:
    if existing and dashboard_exists(Path(existing)):
        return
    database_uuid = identifier("database")
    dataset_uuid = identifier("agg_daily_revenue")
    chart_specs = [
        ("Daily revenue", "echarts_timeseries_bar", {
            "x_axis": "trip_date", "metrics": ["revenue_usd"], "groupby": [], "time_range": "No filter",
            "x_axis_sort_asc": True, "show_legend": False, "rich_tooltip": True,
            "time_grain_sqla": "P1D",
        }),
        ("Trips by payment method", "table", {
            "query_mode": "aggregate", "groupby": ["payment_method_name"], "metrics": ["trip_count", "revenue_usd"],
            "order_by_cols": [], "order_desc": True, "time_range": "No filter",
        }),
    ]
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": ["ROW-TRIPS"], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "NYC Taxi Analytics"}},
        "ROW-TRIPS": {
            "id": "ROW-TRIPS", "type": "ROW", "children": ["CHART-1", "CHART-2"],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
    }
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as bundle:
        def write(name: str, content: dict) -> None:
            bundle.writestr(f"stratum_dashboard/{name}.yaml", yaml.safe_dump(content, sort_keys=False))

        write("metadata", {"version": VERSION, "type": "Dashboard"})
        write("databases/stratum_trino", {
            "database_name": "Stratum Trino",
            "sqlalchemy_uri": os.getenv("SUPERSET_TRINO_URI", "trino://superset@trino:8080/nessie/gold"),
            "expose_in_sqllab": True, "allow_dml": False, "allow_file_upload": False,
            "extra": {}, "uuid": database_uuid, "version": VERSION,
        })
        write("datasets/stratum_trino/agg_daily_revenue", {
            "table_name": "agg_daily_revenue", "schema": "gold", "main_dttm_col": "trip_date",
            "database_uuid": database_uuid, "uuid": dataset_uuid, "version": VERSION,
            "columns": [
                {"column_name": "trip_date", "type": "DATE", "is_dttm": True, "groupby": True, "filterable": True},
                {"column_name": "payment_method_name", "type": "VARCHAR", "groupby": True, "filterable": True},
                {"column_name": "is_airport_trip", "type": "BOOLEAN", "groupby": True, "filterable": True},
                {"column_name": "trip_count", "type": "BIGINT"},
                {"column_name": "total_revenue", "type": "DOUBLE"},
            ],
            "metrics": [
                {"metric_name": "revenue_usd", "verbose_name": "Revenue (USD)", "expression": "SUM(total_revenue)"},
                {"metric_name": "trip_count", "verbose_name": "Trips", "expression": "SUM(trip_count)"},
            ],
        })
        for number, (title, kind, params) in enumerate(chart_specs, 1):
            chart_uuid = identifier(title)
            write(f"charts/chart_{number}", {
                "slice_name": title, "viz_type": kind, "uuid": chart_uuid,
                "dataset_uuid": dataset_uuid, "version": VERSION,
                "params": {"viz_type": kind, "adhoc_filters": [], "row_limit": 1000, **params},
            })
            key = f"CHART-{number}"
            position[key] = {
                "id": key, "type": "CHART", "children": [], "parents": ["ROOT_ID", "GRID_ID", "ROW-TRIPS"],
                "meta": {"chartId": number, "height": 52, "width": 6, "uuid": chart_uuid, "sliceName": title},
            }
        write("dashboards/nyc_taxi_analytics", {
            "dashboard_title": "NYC Taxi Analytics", "slug": "stratum-nyc-taxi", "position": position,
            "metadata": {"native_filter_configuration": [], "color_scheme": "supersetColors"},
            "published": True, "uuid": identifier("dashboard"), "version": VERSION,
        })


if __name__ == "__main__":
    main(*sys.argv[1:])
