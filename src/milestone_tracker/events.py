"""Milestone events: schema, validation and the raw event store.

An event is one statement from the origination system about one loan milestone. The store
keeps one row per distinct payload (everything except `ingested_at`), remembering the
earliest time that payload was ingested and how many copies arrived. That makes the outcome
independent of arrival order:

* an exact redelivery is the same payload again and is dropped (its copy count goes up);
* one `event_id` carrying two different payloads is a conflict and every copy is
  quarantined, so neither version reaches the snapshot.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl

from milestone_tracker.calendar import CALENDAR_FIRST, CALENDAR_LAST
from milestone_tracker.model import ACTIONS, EVENT_MILESTONES

EVENT_SCHEMA: dict[str, pl.DataType] = {
    "event_id": pl.String(),
    "loan_id": pl.String(),
    "milestone": pl.String(),
    "action": pl.String(),
    "milestone_date": pl.Date(),
    "event_time": pl.Datetime("us"),
    "ingested_at": pl.Datetime("us"),
}


class EventValidationError(ValueError):
    """Raised when an event file or row does not match the event schema."""


@dataclass(frozen=True, order=True)
class Event:
    event_id: str
    loan_id: str
    milestone: str
    action: str
    milestone_date: date
    event_time: datetime
    ingested_at: datetime

    @property
    def payload(self) -> tuple[str, str, str, str, date, datetime]:
        """Everything that identifies the event's content (not when it arrived)."""
        return (
            self.event_id,
            self.loan_id,
            self.milestone,
            self.action,
            self.milestone_date,
            self.event_time,
        )


def validate_event(event: Event) -> Event:
    if not event.event_id or not event.loan_id:
        raise EventValidationError("event_id and loan_id must be non-empty")
    if event.milestone not in EVENT_MILESTONES:
        raise EventValidationError(f"unknown milestone {event.milestone!r}")
    if event.action not in ACTIONS:
        raise EventValidationError(f"unknown action {event.action!r}")
    for name, day in (
        ("milestone_date", event.milestone_date),
        ("event_time", event.event_time.date()),
        ("ingested_at", event.ingested_at.date()),
    ):
        if not CALENDAR_FIRST <= day <= CALENDAR_LAST:
            raise EventValidationError(
                f"{name} {day} is outside the calendar range {CALENDAR_FIRST}..{CALENDAR_LAST}"
            )
    return event


def events_to_frame(events: Iterable[Event]) -> pl.DataFrame:
    rows = [
        (
            e.event_id,
            e.loan_id,
            e.milestone,
            e.action,
            e.milestone_date,
            e.event_time,
            e.ingested_at,
        )
        for e in events
    ]
    return pl.DataFrame(rows, schema=EVENT_SCHEMA, orient="row")


def read_events(path: Path | str) -> list[Event]:
    """Read and validate one Parquet batch."""
    frame = pl.read_parquet(path)
    missing = [c for c in EVENT_SCHEMA if c not in frame.columns]
    if missing:
        raise EventValidationError(f"{path}: missing columns {missing}")
    for column, dtype in EVENT_SCHEMA.items():
        if frame.schema[column] != dtype:
            raise EventValidationError(
                f"{path}: column {column} is {frame.schema[column]}, expected {dtype}"
            )
    if frame.select(pl.any_horizontal(pl.all().is_null())).to_series().any():
        raise EventValidationError(f"{path}: null values are not allowed")
    return [validate_event(Event(*row)) for row in frame.select(list(EVENT_SCHEMA)).iter_rows()]


@dataclass(frozen=True)
class IngestResult:
    batch: str
    received: int
    new_payloads: int
    duplicates_dropped: int
    touched_loans: tuple[str, ...]


_COLUMNS = "event_id, loan_id, milestone, action, milestone_date, event_time, ingested_at"
_CHUNK = 400


def ingest(con: duckdb.DuckDBPyConnection, events: Sequence[Event], batch: str) -> IngestResult:
    """Add a batch of events to the raw store and report which loans it touched.

    Touched loans include every loan that holds a copy of any event_id in the batch, since a
    conflicting copy may carry a different loan_id than the one already stored.
    """
    merged: dict[tuple, list] = {}
    for event in events:
        validate_event(event)
        slot = merged.setdefault(event.payload, [event.ingested_at, 0])
        slot[0] = min(slot[0], event.ingested_at)
        slot[1] += 1
    before = _scalar(con, "SELECT count(*) FROM raw_events")
    items = list(merged.items())
    for start in range(0, len(items), _CHUNK):
        chunk = items[start : start + _CHUNK]
        marks = ",".join(["(?, ?, ?, ?, ?, ?, ?, ?)"] * len(chunk))
        params: list = []
        for payload, (ingested, copies) in chunk:
            params.extend([*payload, ingested, copies])
        con.execute(
            f"INSERT INTO raw_events (event_id, loan_id, milestone, action, milestone_date, "
            f"event_time, ingested_at, copies) VALUES {marks} "
            "ON CONFLICT (event_id, loan_id, milestone, action, milestone_date, event_time) "
            "DO UPDATE SET ingested_at = least(raw_events.ingested_at, excluded.ingested_at), "
            "copies = raw_events.copies + excluded.copies",
            params,
        )
    after = _scalar(con, "SELECT count(*) FROM raw_events")
    ids = sorted({e.event_id for e in events})
    touched: list[str] = []
    if ids:
        touched = [
            r[0]
            for r in con.execute(
                "SELECT DISTINCT loan_id FROM raw_events WHERE list_contains(?, event_id) "
                "ORDER BY loan_id",
                [ids],
            ).fetchall()
        ]
    con.execute("INSERT OR REPLACE INTO batches (name, events) VALUES (?, ?)", [batch, len(events)])
    return IngestResult(
        batch=batch,
        received=len(events),
        new_payloads=after - before,
        duplicates_dropped=len(events) - (after - before),
        touched_loans=tuple(touched),
    )


def _scalar(con: duckdb.DuckDBPyConnection, sql: str):
    return con.execute(sql).fetchone()[0]


def _visibility(ingested_by: date | None) -> tuple[str, list]:
    if ingested_by is None:
        return "TRUE", []
    return "ingested_at < ?", [
        datetime.combine(ingested_by + timedelta(days=1), datetime.min.time())
    ]


def clean_events(
    con: duckdb.DuckDBPyConnection,
    loans: Collection[str] | None = None,
    ingested_by: date | None = None,
) -> list[Event]:
    """Events that reach the fold: visible by `ingested_by`, with conflicting event_ids removed.

    Conflicts are detected over every loan, then the result is narrowed to `loans`.
    """
    visible, params = _visibility(ingested_by)
    sql = (
        f"WITH visible AS (SELECT {_COLUMNS} FROM raw_events WHERE {visible}) "
        f"SELECT {_COLUMNS} FROM visible WHERE event_id NOT IN "
        "(SELECT event_id FROM visible GROUP BY event_id HAVING count(*) > 1)"
    )
    if loans is not None:
        sql += " AND list_contains(?, loan_id)"
        params = [*params, sorted(loans)]
    sql += " ORDER BY loan_id, milestone, event_time, event_id"
    return [Event(*row) for row in con.execute(sql, params).fetchall()]


def quarantined(con: duckdb.DuckDBPyConnection, ingested_by: date | None = None) -> list[Event]:
    """Every stored copy of every event_id that arrived with conflicting payloads."""
    visible, params = _visibility(ingested_by)
    sql = (
        f"WITH visible AS (SELECT {_COLUMNS} FROM raw_events WHERE {visible}) "
        f"SELECT {_COLUMNS} FROM visible WHERE event_id IN "
        "(SELECT event_id FROM visible GROUP BY event_id HAVING count(*) > 1) "
        "ORDER BY event_id, milestone_date, event_time, loan_id"
    )
    return [Event(*row) for row in con.execute(sql, params).fetchall()]


def quarantined_ids(con: duckdb.DuckDBPyConnection, ingested_by: date | None = None) -> list[str]:
    return sorted({e.event_id for e in quarantined(con, ingested_by)})
