"""Optional, read-only Last Meeting lookup for the live game-details response."""

from concurrent.futures import TimeoutError
from datetime import date
from decimal import Decimal, InvalidOperation
from time import monotonic

from google.cloud import bigquery

from queries import game_queries
from utils.logging_setup import log_event


# Provisional until measured against the configured dev serving runtime.
LOOKUP_TIMEOUT_SECONDS = 2.0
MAX_ROWS = 100


def previous_meeting_sql(config):
    schedule = config.league_table("schedule")
    scores = config.scores_table("scores")
    return f"""
        WITH eligible AS (
            SELECT gameID, gameDate
            FROM `{schedule}`
            WHERE gameDate < @game_date
              AND gameID IS DISTINCT FROM @game_id
              AND seasonType IN ('Regular Season', 'Postseason')
              AND gameStatus IN ('Final', 'Final/OT')
              AND ((teamIDAway = @away_id AND teamIDHome = @home_id)
                OR (teamIDAway = @home_id AND teamIDHome = @away_id))
        ),
        latest_ids AS (
            SELECT DISTINCT gameID
            FROM eligible
            WHERE gameDate = (SELECT MAX(gameDate) FROM eligible)
        )
        SELECT DISTINCT
            s.gameID AS game_id, s.gameDate AS game_date,
            s.teamIDAway AS away_id, s.teamIDHome AS home_id,
            s.away AS away_team, s.home AS home_team,
            s.seasonType AS season_type, s.gameStatus AS game_status,
            p.team_type, CASE p.team_type
                WHEN 'away' THEN p.awayPts
                WHEN 'home' THEN p.homePts
            END AS points
        FROM latest_ids i
        JOIN `{schedule}` s ON s.gameID IS NOT DISTINCT FROM i.gameID
        LEFT JOIN `{scores}` p ON p.gameID = s.gameID
        LIMIT {MAX_ROWS + 1}
    """


def _target(header):
    game_id = header["game_id"]
    game_date = date.fromisoformat(str(header["game_date"]))
    away_id = header["away_team"]["id"]
    home_id = header["home_team"]["id"]
    if not all(isinstance(v, str) and v.strip() for v in (game_id, away_id, home_id)):
        raise ValueError("missing game/team identity")
    if away_id == home_id:
        raise ValueError("identical teams")
    return game_id, game_date, away_id, home_id


def _points(value):
    try:
        number = Decimal(str(value))
        if (number.is_finite() and 0 <= number <= 2**63 - 1
                and number == number.to_integral_value()):
            return int(number)
    except (InvalidOperation, ValueError):
        pass
    raise ValueError("invalid score")


def verify_rows(rows, target):
    """Validate all returned versions of the latest candidate; never fall back."""
    if not rows:
        return None, "no_prior_game"
    if len(rows) > MAX_ROWS:
        return None, "ambiguous_schedule_or_score"
    fields = ("game_id", "game_date", "away_id", "home_id", "away_team",
              "home_team", "season_type", "game_status")
    identities = {tuple(row[k] for k in fields) for row in rows}
    if len(identities) != 1:
        return None, "ambiguous_schedule"
    gid, game_date, aid, hid, away, home, phase, status = identities.pop()
    target_id, target_date, target_away, target_home = target
    if (not all(isinstance(v, str) and v.strip() for v in (gid, away, home))
            or gid == target_id or away == home
            or {aid, hid} != {target_away, target_home}
            or phase not in {"Regular Season", "Postseason"}
            or status not in {"Final", "Final/OT"}
            or not game_date or date.fromisoformat(str(game_date)) >= target_date):
        return None, "invalid_schedule"
    scores = {"away": set(), "home": set()}
    try:
        for row in rows:
            side, value = row["team_type"], row["points"]
            if side in scores and value is not None:
                scores[side].add(_points(value))
    except ValueError:
        return None, "invalid_score"
    if any(len(values) != 1 for values in scores.values()):
        return None, "score_unavailable_or_conflicting"
    return {
        "game_id": gid, "game_date": str(game_date),
        "away_team": away, "home_team": home,
        "away_score": scores["away"].pop(), "home_score": scores["home"].pop(),
    }, "available"


def get_previous_meeting(header):
    """Return a compact prior final or None; optional dependencies fail open."""
    started = monotonic()
    outcome = "invalid_header"
    job = None
    error_type = None
    try:
        target = _target(header)
        game_id, game_date, away_id, home_id = target
    except (KeyError, TypeError, ValueError):
        target = None
    try:
        if target is None:
            return None
        config = game_queries.RUNTIME_CONFIG
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("game_id", "STRING", game_id),
                bigquery.ScalarQueryParameter("game_date", "DATE", game_date),
                bigquery.ScalarQueryParameter("away_id", "STRING", away_id),
                bigquery.ScalarQueryParameter("home_id", "STRING", home_id),
            ],
            job_timeout_ms=int(LOOKUP_TIMEOUT_SECONDS * 1000),
        )
        job = game_queries.client.query(
            previous_meeting_sql(config), job_config=job_config,
            timeout=LOOKUP_TIMEOUT_SECONDS, retry=None, job_retry=None,
        )
        remaining = LOOKUP_TIMEOUT_SECONDS - (monotonic() - started)
        if remaining <= 0:
            raise TimeoutError()
        rows = list(job.result(timeout=remaining, retry=None, job_retry=None,
                               max_results=MAX_ROWS + 1, page_size=MAX_ROWS + 1))
        if monotonic() - started > LOOKUP_TIMEOUT_SECONDS:
            raise TimeoutError()
        payload, outcome = verify_rows(rows, target)
        return payload
    except Exception as exc:
        error_type = type(exc).__name__
        outcome = ("timeout" if isinstance(exc, TimeoutError)
                   or error_type in {"DeadlineExceeded", "GatewayTimeout"}
                   else "dependency_failure")
        return None
    finally:
        log_event(
            "warning" if error_type else "info", "previous_meeting_lookup",
            game_id=(header or {}).get("game_id") if isinstance(header, dict) else None,
            outcome=outcome, duration_ms=round((monotonic() - started) * 1000, 1),
            bytes_processed=getattr(job, "total_bytes_processed", None),
            bytes_billed=getattr(job, "total_bytes_billed", None),
            error_type=error_type,
        )
