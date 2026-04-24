from __future__ import annotations

from datetime import date, datetime

from milestone_tracker.events import Event


def ev(
    event_id: str,
    loan: str,
    milestone: str,
    day: str,
    *,
    action: str = "set",
    at: str | None = None,
    ingested: str | None = None,
) -> Event:
    """Build an event; times default to 09:00 on the milestone date, ingested an hour later."""
    when = datetime.fromisoformat(at or f"{day}T09:00:00")
    seen = datetime.fromisoformat(ingested or f"{when.date()}T10:00:00")
    return Event(event_id, loan, milestone, action, date.fromisoformat(day), when, seen)
