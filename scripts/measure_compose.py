"""Sample live Compose container CPU and memory while a release check runs."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Thread


def stats(containers: list[str]) -> dict:
    output = subprocess.check_output(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers],
        text=True, timeout=15,
    )
    return {
        "at_utc": datetime.now(UTC).isoformat(),
        "workspace_free_bytes": shutil.disk_usage(Path.cwd()).free,
        "containers": [json.loads(line) for line in output.splitlines() if line.strip()],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    command = options.command[1:] if options.command[:1] == ["--"] else options.command
    if not command:
        parser.error("Supply the command to measure after --.")
    containers = subprocess.check_output(
        ["docker", "compose", "--profile", "full", "ps", "--status", "running", "-q"],
        text=True, timeout=20,
    ).splitlines()
    if not containers:
        parser.error("Start the Compose project before measuring.")
    options.output.parent.mkdir(parents=True, exist_ok=True)
    stopped = Event()
    errors = []
    with options.output.open("w") as report:
        def record() -> None:
            try:
                while not stopped.is_set():
                    report.write(json.dumps(stats(containers)) + "\n")
                    report.flush()
                    stopped.wait(5)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                errors.append(error)

        report.write(json.dumps(stats(containers)) + "\n")
        reader = Thread(target=record, daemon=True)
        reader.start()
        try:
            subprocess.run(command, check=True)
        finally:
            stopped.set()
            reader.join()
        if errors:
            raise RuntimeError("Docker resource sampling could not finish.") from errors[0]


if __name__ == "__main__":
    main()
