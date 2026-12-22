"""Preview calendar-driven launches for the existing GameLens pregame job."""

import argparse
import json
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from runtime_config import load_runtime_config


EASTERN = ZoneInfo("America/New_York")
LEAD = timedelta(hours=1)
REPLAY_STATUSES = ("final", "final/ot", "in progress", "live")


def read_calendar(client, config, first_day, last_day, *, replay, game_ids=None):
    from google.cloud import bigquery

    statuses = ("scheduled", *REPLAY_STATUSES) if replay else ("scheduled",)
    game_filter = "AND gameID IN UNNEST(@game_ids)" if game_ids is not None else ""
    query = f"""
        WITH schedule AS (
            SELECT DISTINCT gameID AS game_id, SAFE_CAST(gameDate AS DATE) AS game_date,
                SAFE_CAST(gameTime_epoch AS TIMESTAMP) AS kickoff
            FROM `{config.league_table('schedule')}`
            WHERE CAST(season AS STRING) = @season
              AND LOWER(TRIM(gameStatus)) IN UNNEST(@statuses)
              AND LOWER(TRIM(seasonType)) IN ('regular season', 'postseason')
              {game_filter}
        )
        SELECT game_id, kickoff FROM schedule
        WHERE DATE(kickoff, 'America/New_York') BETWEEN @first_day AND @last_day
           OR (kickoff IS NULL AND game_date BETWEEN @first_day AND @last_day)
        ORDER BY kickoff, game_id
    """
    parameters = [
        bigquery.ScalarQueryParameter("season", "STRING", config.active_season),
        bigquery.ArrayQueryParameter("statuses", "STRING", statuses),
        bigquery.ScalarQueryParameter("first_day", "DATE", first_day),
        bigquery.ScalarQueryParameter("last_day", "DATE", last_day),
    ]
    if game_ids is not None:
        parameters.append(bigquery.ArrayQueryParameter("game_ids", "STRING", game_ids))
    return list(client.query(query, job_config=bigquery.QueryJobConfig(
        query_parameters=parameters,
    )).result())


def plan_slots(rows, first_day, last_day, *, not_before=None, through_slot=None):
    """Return the useful slots on the deployed Eastern cron and any uncovered games."""
    if first_day > last_day:
        raise ValueError("The start date must be on or before the end date.")

    games = {}
    for row in rows:
        game_id, kickoff = row["game_id"], row["kickoff"]
        if not game_id or kickoff is None or kickoff.utcoffset() is None:
            raise ValueError(f"Calendar row has no game ID or valid kickoff: {game_id!r}")
        kickoff = kickoff.astimezone(timezone.utc)
        if games.setdefault(game_id, kickoff) != kickoff:
            raise ValueError(f"Calendar has conflicting kickoffs for {game_id}")

    ordered_games = sorted(
        (game_id, kickoff) for game_id, kickoff in games.items()
        if first_day <= kickoff.astimezone(EASTERN).date() <= last_day
        and (not_before is None or kickoff > not_before)
    )
    uncovered = {game_id for game_id, _ in ordered_games}
    slots = []
    for offset in range((last_day - first_day).days + 1):
        day = first_day + timedelta(days=offset)
        # Match the current */30 8-22 cron and the job's 60-minute lead.
        for minute in range(8 * 60, 23 * 60, 30):
            hour, minute_of_hour = divmod(minute, 60)
            eastern_slot = datetime.combine(day, time(hour, minute_of_hour), EASTERN)
            slot = eastern_slot.astimezone(timezone.utc)
            if not_before is not None and slot < not_before:
                continue
            if through_slot is not None and slot > through_slot:
                break
            game_ids = [game_id for game_id, kickoff in ordered_games if slot < kickoff <= slot + LEAD]
            if game_ids:
                slots.append({
                    "task_id": slot.strftime("pregame-%Y%m%dT%H%M%SZ"),
                    "scheduled_at_et": eastern_slot.isoformat(),
                    "scheduled_at_utc": slot.isoformat(),
                    "game_ids": game_ids,
                })
                uncovered.difference_update(game_ids)
    return {"slots": slots, "uncovered_game_ids": sorted(uncovered)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-date", type=date.fromisoformat, help="First Eastern game date, default today")
    parser.add_argument("--through", type=date.fromisoformat, help="Last Eastern game date, default first date")
    parser.add_argument("--replay", action="store_true", help="Include completed games and past slots")
    args = parser.parse_args()
    first_day = args.from_date or datetime.now(EASTERN).date()
    last_day = args.through or first_day
    if first_day > last_day:
        parser.error("--from-date must be on or before --through")

    from google.cloud import bigquery

    config = load_runtime_config()
    client = bigquery.Client(project=config.project_id)
    rows = read_calendar(client, config, first_day, last_day, replay=args.replay)
    not_before = None if args.replay else datetime.now(timezone.utc)
    plan = plan_slots(rows, first_day, last_day, not_before=not_before)
    print(json.dumps({
        "mode": "replay" if args.replay else "preview",
        "first_day_et": first_day.isoformat(),
        "last_day_et": last_day.isoformat(),
        "launch_count": len(plan["slots"]),
        **plan,
    }, indent=2))


if __name__ == "__main__":
    main()
