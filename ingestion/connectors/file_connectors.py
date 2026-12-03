"""Ingestion connectors for CSV, JSON, NDJSON, and Parquet files."""

from __future__ import annotations

import csv
import json
from abc import abstractmethod
from itertools import chain, islice
from pathlib import Path
from typing import Any, Iterable

from ingestion.connectors.base import BaseConnector, IngestionMode, execute_with_retry


class FileConnector(BaseConnector):
    extensions: frozenset[str]

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[Any]]:
        path = Path(self.config.options["path"])
        paths = sorted(p for p in path.iterdir() if p.suffix.lower() in self.extensions) if path.is_dir() else [path]
        rows = chain.from_iterable(self.read_rows(file_path, run_id) for file_path in paths)
        yield from self.batch_records(self.filter_watermark(rows, checkpoint))

    @abstractmethod
    def read_rows(self, path: Path, run_id: str | None) -> Iterable[Any]:
        """Read source rows without applying the ingestion window."""


class CsvConnector(FileConnector):
    source_type = "csv"
    extensions = frozenset({".csv"})

    def read_rows(self, path: Path, run_id: str | None) -> Iterable[dict[str, Any]]:
        stream = execute_with_retry(
            lambda: path.open("r", encoding="utf-8-sig", newline=""),
            self.config.retry_policy,
            f"open_csv:{path.name}",
            run_id,
        )
        with stream:
            for row in csv.DictReader(stream, delimiter=self.config.options.get("delimiter", ",")):
                if None in row:
                    yield {"_corrupt_record": json.dumps(row)}
                else:
                    yield row


def _json_lines(lines: Iterable[str]) -> Iterable[dict[str, Any]]:
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line)
        except json.JSONDecodeError:
            parsed = None
        yield parsed if isinstance(parsed, dict) else {"_corrupt_record": line}


class JsonConnector(FileConnector):
    source_type = "json"
    extensions = frozenset({".json", ".jsonl", ".ndjson"})

    def read_rows(self, path: Path, run_id: str | None) -> Iterable[Any]:
        stream = execute_with_retry(
            lambda: path.open(encoding="utf-8-sig"),
            self.config.retry_policy,
            f"open_json:{path.name}",
            run_id,
        )
        with stream:
            if path.suffix.lower() in {".jsonl", ".ndjson"}:
                yield from _json_lines(stream)
                return
            text = stream.read().strip()
            if not text:
                return
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                if text.startswith("["):
                    yield {"_corrupt_record": text}
                else:
                    yield from _json_lines(text.splitlines())
            else:
                if isinstance(parsed, list):
                    yield from parsed
                else:
                    yield parsed


class ParquetConnector(FileConnector):
    source_type = "parquet"
    extensions = frozenset({".parquet"})

    def extract_batches(
        self,
        checkpoint: str | None = None,
        run_id: str | None = None,
    ) -> Iterable[list[Any]]:
        batches = super().extract_batches(checkpoint, run_id)
        limit = self.config.options.get("limit")
        if limit is None:
            yield from batches
            return
        if self.config.mode == IngestionMode.INCREMENTAL and self.config.watermark_column:
            raise ValueError("Use a Parquet row limit with full or backfill mode to preserve checkpoint coverage")
        rows = islice(chain.from_iterable(batches), int(limit))
        yield from self.batch_records(rows)

    def read_rows(self, path: Path, run_id: str | None) -> Iterable[dict[str, Any]]:
        import pyarrow.parquet as pq

        parquet = execute_with_retry(
            lambda: pq.ParquetFile(path),
            self.config.retry_policy,
            f"open_parquet:{path.name}",
            run_id,
        )
        with parquet:
            for batch in parquet.iter_batches(batch_size=self.config.batch_size):
                yield from batch.to_pylist()
