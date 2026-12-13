"""Recreate monthly dbt snapshot history in an isolated, empty snapshot schema."""
import argparse
import json
import subprocess
from datetime import date
from pathlib import Path


def boundaries(start, end):
    if start > end or start.day != 1 or end.day != 1:
        raise ValueError("Use ordered month starts (YYYY-MM-01)")
    while start <= end:
        start = date(start.year + (start.month == 12), start.month % 12 + 1, 1)
        yield start.isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat, default=date(2020, 5, 1))
    parser.add_argument("--end", type=date.fromisoformat, default=date(2021, 4, 1))
    args = parser.parse_args()
    stops = list(boundaries(args.start, args.end))

    def dbt(*cmd):
        subprocess.run(["dbt", *cmd, "--threads", "1"], check=True,
                       cwd=Path(__file__).resolve().parents[1] / "dbt_cloud")

    dbt("run-operation", "require_empty_snapshots")
    dbt("build", "--full-refresh", "--select", "+host_observations", "+listing_observations",
        "--indirect-selection", "cautious")
    for stop in stops:
        dbt("snapshot", "--vars", json.dumps({"snapshot_before": stop}))
    dbt("test", "--select", "snapshot_coverage", "--vars", json.dumps({"require_history": True}))


if __name__ == "__main__":
    main()
