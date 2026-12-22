"""Grade the seven completed Eastern schedule dates on a daily Cloud Run job."""

import argparse
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from google.cloud import bigquery

from ops.claim_health.grade_observed import START, run
from ops.claim_health.report import PROJECT, add_claim_health_target_args


def daily_bounds(today: date) -> tuple[date, date] | None:
    """Return the inclusive schedule window, clipped to the grading cutoff."""
    through = today - timedelta(days=1)
    if through < START:
        return None
    return max(START, today - timedelta(days=7)), through


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_claim_health_target_args(parser)
    args = parser.parse_args()
    if args.write_dev and args.environment != "dev":
        parser.error("--write-dev requires --environment dev")

    today = datetime.now(ZoneInfo("America/New_York")).date()
    bounds = daily_bounds(today)
    if bounds is None:
        print(f"No schedule dates to grade before {START} in America/New_York.")
        return

    start, through = bounds
    write = args.write or args.write_dev
    print(f"Daily grading window (America/New_York): {start} through {through}. "
          f"Environment: {args.environment}. Mode: {'write' if write else 'read-only'}.")
    run(bigquery.Client(project=PROJECT), start, through, write, environment=args.environment)


if __name__ == "__main__":
    main()
