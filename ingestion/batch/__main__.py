"""Run a configured connector into staged NDJSON with checkpointing and audit."""

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from ingestion.batch.runner import BatchIngestionRunner, LocalJsonlSink, S3LandingSink
from ingestion.config import get_settings
from ingestion.connectors.base import ConnectorConfig
from ingestion.connectors.checkpoint import StateStore


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="ConnectorConfig JSON")
    parser.add_argument("--output", type=Path, default=Path("data/landing"))
    parser.add_argument("--checkpoint-dir", type=Path, default=Path("data/connector-state"))
    parser.add_argument("--s3", action="store_true")
    parser.add_argument("--postgres-state", action="store_true")
    parser.add_argument("--run-id")
    args = parser.parse_args()

    config = ConnectorConfig.model_validate_json(args.config.read_text(encoding="utf-8"))
    settings = get_settings()
    if args.s3:
        s3 = settings.s3
        sink = S3LandingSink(
            endpoint_url=s3.endpoint, access_key=s3.access_key, secret_key=s3.secret_key,
            region=s3.region, warehouse_bucket=s3.bucket_warehouse, quarantine_bucket=s3.bucket_quarantine,
        )
    else:
        sink = LocalJsonlSink(args.output)
    state = StateStore(pg_dsn=settings.postgres.dsn) if args.postgres_state else StateStore(
        local_state_dir=args.checkpoint_dir
    )
    metrics = BatchIngestionRunner(state, sink.write_valid, sink.write_quarantine).run(config, args.run_id)
    print(json.dumps(asdict(metrics), default=str))


if __name__ == "__main__":
    main()
