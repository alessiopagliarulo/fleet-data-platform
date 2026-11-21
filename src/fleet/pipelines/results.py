"""Write results/<name>.json with generated_at, git_sha, baseline and the numbers."""

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from fleet.config import REPO_ROOT


def git_sha() -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],  # noqa: S607
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def write_results(name: str, baseline: str, numbers: dict, directory: Path | None = None) -> Path:
    path = (directory or REPO_ROOT / "results") / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": git_sha(),
        "baseline": baseline,
        "numbers": numbers,
    }
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n")
    return path
