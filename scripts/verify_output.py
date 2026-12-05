"""Refuse to publish unchanged or partial output after a collector attempt."""
import json
from pathlib import Path
import subprocess
import sys


def verify(previous, latest, log, exit_code):
    status = "COMPLETE" if exit_code == 0 else "FAILED"
    if (not latest["run_id"] or latest["run_id"] == previous["run_id"]
        or latest["status"] != status
        or any(latest[key] != log[-1][key] for key in ("run_id", "generated_at", "status"))):
        raise ValueError("No matching new collector output; old snapshot was not refreshed.")


if __name__ == "__main__":
    try:
        previous = json.loads(subprocess.check_output(["git", "show", "HEAD:data/latest.json"]))
        latest, log = (json.loads(Path("data", name).read_bytes())
                       for name in ("latest.json", "run_log.json"))
        verify(previous, latest, log, int(sys.argv[1]))
    except (OSError, ValueError, IndexError, KeyError, TypeError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Collector output verification failed: {exc}")
