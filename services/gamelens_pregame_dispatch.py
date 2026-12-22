"""Plan and optionally enqueue pregame capture after a daily calendar refresh."""

from datetime import datetime, time, timedelta, timezone
import os

from requests import RequestException

from plan_pregame_capture import EASTERN, LEAD, plan_slots, read_calendar


REGION = "us-central1"
CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"


def require_scheduler_identity(settings, authorization):
    from google.auth.exceptions import GoogleAuthError
    from google.auth.transport.requests import Request
    from google.oauth2.id_token import verify_oauth2_token

    audience = settings.get("GAMELENS_PREGAME_SCHEDULER_AUDIENCE", "").strip()
    caller = settings.get("GAMELENS_PREGAME_SCHEDULER_CALLER", "").strip()
    scheme, _, token = authorization.partition(" ")
    if not audience or not caller or scheme.lower() != "bearer" or not token:
        raise PermissionError("Pregame dispatch requires the configured Scheduler identity")
    try:
        claims = verify_oauth2_token(token, Request(), audience=audience)
    except (GoogleAuthError, ValueError) as exc:
        raise PermissionError("Pregame Scheduler token verification failed") from exc
    if claims.get("email_verified") is not True or claims.get("email") != caller:
        raise PermissionError("Pregame Scheduler identity does not match the configured caller")


def enqueue_capture_slots(config, invoker, slots):
    from google.auth import default
    from google.auth.exceptions import GoogleAuthError
    from google.auth.transport.requests import AuthorizedSession

    suffix = "-dev" if config.is_dev else ""
    location = f"projects/{config.project_id}/locations/{REGION}"
    queue = f"{location}/queues/gamelens-pregame-dispatch{suffix}"
    job = f"{location}/jobs/gamelens-pregame-capture{suffix}"
    credentials, _ = default(scopes=[CLOUD_PLATFORM_SCOPE])
    receipt = {"enqueued": [], "already_enqueued": [], "failed_tasks": []}

    with AuthorizedSession(credentials) as session:
        for slot in slots:
            task_id = slot["task_id"]
            task = {
                "name": f"{queue}/tasks/{task_id}",
                "scheduleTime": slot["scheduled_at_utc"],
                "httpRequest": {
                    "url": f"https://run.googleapis.com/v2/{job}:run",
                    "httpMethod": "POST",
                    "headers": {"Content-Type": "application/json"},
                    "body": "e30=",  # Base64 for the empty JSON Cloud Run request.
                    "oauthToken": {"serviceAccountEmail": invoker, "scope": CLOUD_PLATFORM_SCOPE},
                },
            }
            try:
                response = session.post(
                    f"https://cloudtasks.googleapis.com/v2/{queue}/tasks",
                    json={"task": task},
                    timeout=(3, 10),
                )
                if response.status_code == 409 and response.json().get("error", {}).get("status") == "ALREADY_EXISTS":
                    receipt["already_enqueued"].append(task_id)
                else:
                    response.raise_for_status()
                    receipt["enqueued"].append(task_id)
            except (GoogleAuthError, RequestException, ValueError) as exc:
                receipt["failed_tasks"].append({"task_id": task_id, "error": str(exc)})

    return receipt


def plan_after_refresh(config, refresh, *, authorization="", environ=None, now=None):
    """Use only games confirmed by this refresh, including tomorrow's 8 a.m. slot."""
    settings = os.environ if environ is None else environ
    mode = settings.get("GAMELENS_PREGAME_DISPATCH_MODE", "off").strip().lower()
    if mode == "off" or config.is_controlled_replay:
        return None
    if mode not in {"preview", "dispatch"}:
        raise ValueError("GAMELENS_PREGAME_DISPATCH_MODE must be off, preview, or dispatch")

    invoker = settings.get("GAMELENS_PREGAME_TASK_INVOKER", "").strip()
    if mode == "dispatch":
        if not invoker.endswith(f"@{config.project_id}.iam.gserviceaccount.com"):
            raise ValueError("Dispatch requires GAMELENS_PREGAME_TASK_INVOKER in the queue project")
        require_scheduler_identity(settings, authorization)

    now = datetime.now(timezone.utc) if now is None else now
    today = now.astimezone(EASTERN).date()
    tomorrow = today + timedelta(days=1)
    through_slot = datetime.combine(tomorrow, time(8), EASTERN).astimezone(timezone.utc)
    refreshed = refresh.get("refreshed_game_ids", {})
    days = [day.strftime("%Y%m%d") for day in (today, tomorrow)]
    skipped_dates = [day for day in days if day not in refreshed]
    selected_ids = sorted({game_id for day in days for game_id in refreshed.get(day, ())})
    rows = []
    if selected_ids:
        from google.cloud import bigquery

        rows = read_calendar(bigquery.Client(project=config.project_id), config, today, tomorrow,
                             replay=False, game_ids=selected_ids)
        rows = [row for row in rows if row["kickoff"] is None or row["kickoff"] <= through_slot + LEAD]

    plan = plan_slots(rows, today, tomorrow, not_before=now, through_slot=through_slot)
    receipt = {"enqueued": [], "already_enqueued": [], "failed_tasks": []}
    if mode == "dispatch" and plan["slots"]:
        receipt = enqueue_capture_slots(config, invoker, plan["slots"])

    status = "complete"
    if receipt["failed_tasks"] or skipped_dates or plan["uncovered_game_ids"]:
        status = "partial_failure"
    if len(skipped_dates) == len(days):
        status = "calendar_unavailable"
    return {"mode": mode, "status": status, "skipped_dates": skipped_dates, **plan, **receipt}
