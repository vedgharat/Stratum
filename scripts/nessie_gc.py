"""Preview, review, or explicitly apply reference-aware Nessie orphan cleanup."""

from __future__ import annotations

import argparse
import subprocess
from datetime import datetime, timedelta, timezone
from uuid import UUID


COMPOSE = ["docker", "compose", "--env-file", ".env", "--profile", "core"]
GC = [*COMPOSE, "run", "--rm", "-T", "--no-deps", "nessie-gc"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    preview = actions.add_parser("preview", help="Record candidate files without deleting them.")
    preview.add_argument("--retain", default="P7D", help="Nessie commit cutoff, such as P7D or NONE.")
    preview.add_argument("--min-file-age-hours", default=72, type=int)
    actions.add_parser("list", help="List candidate files for a completed preview.").add_argument("live_set", type=UUID)
    apply = actions.add_parser("apply", help="Delete files in a reviewed, quiesced preview.")
    apply.add_argument("live_set", type=UUID)
    apply.add_argument("--confirm-quiesced", action="store_true", required=True)
    args = parser.parse_args()
    if args.action == "preview":
        if args.min_file_age_hours < 0:
            parser.error("--min-file-age-hours must be non-negative")
        cutoff = datetime.now(timezone.utc) - timedelta(hours=args.min_file_age_hours)
        subprocess.run([
            *COMPOSE, "exec", "-T", "postgres", "sh", "-ec",
            'psql -X --set ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" '
            '-c "CREATE SCHEMA IF NOT EXISTS nessie_gc"',
        ], check=True)
        subprocess.run([
            *GC, "create-sql-schema", "--jdbc", "--jdbc-schema=CREATE_IF_NOT_EXISTS",
        ], check=True)
        subprocess.run([
            *GC, "gc", "--jdbc", "--defer-deletes", f"--default-cutoff={args.retain}",
            "--max-file-modification", cutoff.isoformat(timespec="seconds"),
        ], check=True)
    else:
        command = "list-deferred" if args.action == "list" else "deferred-deletes"
        subprocess.run([*GC, command, "--jdbc", "--live-set-id", str(args.live_set)], check=True)


if __name__ == "__main__":
    main()
