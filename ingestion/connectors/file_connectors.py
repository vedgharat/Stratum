"""File-based ingestion connectors: CSV, JSON/NDJSON, and Parquet."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable

import pyarrow.parquet as pq

from ingestion.connectors.base import BaseConnector, IngestionMode, execute_with_retry


def _filter_watermark(
    rows: list[dict[str, Any]],
    mode: IngestionMode,
    watermark_column: str | None,
    checkpoint: str | None,
    backfill_start: str | None,
    backfill_end: str | None,
) -> list[dict[str, Any]]:
    if not watermark_column:
        return rows
    filtered: list[dict[str, Any]] = []
    for row in rows:
        wm = row.get(watermark_column)
        wm_str = str(wm) if wm is not None else None
        if mode == IngestionMode.INCREMENTAL and checkpoint and wm_str is not None:
            if wm_str <= checkpoint:
                continue
        if mode == IngestionMode.BACKFILL and wm_str is not None:
            if backfill_start and wm_str < backfill_start:
                continue
            if backfill_end and wm_str > backfill_end:
                continue
        filtered.append(row)
    return filtered


class CsvConnector(BaseConnector):
    source_type = "csv"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        path = Path(self.config.options["path"])
        delimiter = self.config.options.get("delimiter", ",")
        paths = sorted(path.glob("*.csv")) if path.is_dir() else [path]

        batch: list[dict[str, Any]] = []
        for file_path in paths:
            def _read_csv(fp: Path = file_path) -> list[dict[str, Any]]:
                with fp.open("r", encoding="utf-8", newline="") as f:
                    reader = csv.DictReader(f, delimiter=delimiter)
                    return [dict(r) for r in reader]

            rows = execute_with_retry(_read_csv, self.config.retry_policy, f"read_csv:{file_path.name}", run_id)
            rows = _filter_watermark(
                rows,
                self.config.mode,
                self.config.watermark_column,
                checkpoint,
                self.config.backfill_start,
                self.config.backfill_end,
            )
            for r in rows:
                batch.append(r)
                if len(batch) >= self.config.batch_size:
                    yield batch
                    batch = []
        if batch:
            yield batch


class JsonConnector(BaseConnector):
    source_type = "json"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        path = Path(self.config.options["path"])
        paths = sorted(list(path.glob("*.json")) + list(path.glob("*.jsonl"))) if path.is_dir() else [path]

        batch: list[dict[str, Any]] = []
        for file_path in paths:
            def _read_json(fp: Path = file_path) -> list[dict[str, Any]]:
                text = fp.read_text(encoding="utf-8").strip()
                if not text:
                    return []
                if text.startswith("["):
                    data = json.loads(text)
                    return data if isinstance(data, list) else [{"_corrupt_record": text}]
                out: list[dict[str, Any]] = []
                for line in text.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        parsed = json.loads(line)
                        out.append(parsed if isinstance(parsed, dict) else {"_corrupt_record": line})
                    except json.JSONDecodeError:
                        out.append({"_corrupt_record": line})
                return out

            rows = execute_with_retry(_read_json, self.config.retry_policy, f"read_json:{file_path.name}", run_id)
            rows = _filter_watermark(
                rows,
                self.config.mode,
                self.config.watermark_column,
                checkpoint,
                self.config.backfill_start,
                self.config.backfill_end,
            )
            for r in rows:
                batch.append(r)
                if len(batch) >= self.config.batch_size:
                    yield batch
                    batch = []
        if batch:
            yield batch


class ParquetConnector(BaseConnector):
    source_type = "parquet"

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[dict[str, Any]]]:
        path = Path(self.config.options["path"])
        paths = sorted(path.glob("*.parquet")) if path.is_dir() else [path]
        max_rows_limit = self.config.options.get("limit")
        emitted = 0

        for file_path in paths:
            pf = execute_with_retry(
                lambda fp=file_path: pq.ParquetFile(fp),
                self.config.retry_policy,
                f"open_parquet:{file_path.name}",
                run_id,
            )
            for rg_batch in pf.iter_batches(batch_size=self.config.batch_size):
                rows = rg_batch.to_pylist()
                rows = _filter_watermark(
                    rows,
                    self.config.mode,
                    self.config.watermark_column,
                    checkpoint,
                    self.config.backfill_start,
                    self.config.backfill_end,
                )
                if max_rows_limit is not None:
                    remaining = int(max_rows_limit) - emitted
                    if remaining <= 0:
                        return
                    rows = rows[:remaining]
                if rows:
                    emitted += len(rows)
                    yield rows
