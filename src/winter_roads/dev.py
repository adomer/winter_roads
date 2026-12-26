"""Start Dagster locally: python -m winter_roads.dev"""

import os
import subprocess
import sys

from winter_roads.config import REPO_ROOT

# DuckDB allows one writer at a time, so only one run may be active.
INSTANCE_CONFIG = """\
concurrency:
  runs:
    max_concurrent_runs: 1
telemetry:
  enabled: false
"""


def main() -> None:
    home = REPO_ROOT / ".dagster_home"
    home.mkdir(exist_ok=True)
    (home / "dagster.yaml").write_text(INSTANCE_CONFIG, encoding="utf-8")
    os.environ["DAGSTER_HOME"] = str(home)
    command = [sys.executable, "-m", "dagster", "dev", "-m", "winter_roads.definitions"]
    raise SystemExit(subprocess.call([*command, *sys.argv[1:]], cwd=REPO_ROOT))


if __name__ == "__main__":
    main()
