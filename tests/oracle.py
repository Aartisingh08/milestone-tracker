"""An independent reference implementation of the snapshot, written the slow, obvious way.

It sees only events ingested on or before a date, drops conflicting event_ids, folds each
milestone by sorting, and counts business days by walking the calendar one day at a time
against a hand-written holiday list.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

from milestone_tracker.events import Event
from milestone_tracker.model import LAG_PAIRS, MILESTONES, SNAPSHOT_COLUMNS, TERMINALS

HOLIDAYS = {
    date.fromisoformat(d)
    for d in (
        "2025-01-01 2025-01-20 2025-02-17 2025-05-26 2025-06-19 2025-07-04 2025-09-01 "
        "2025-10-13 2025-11-11 2025-11-27 2025-12-25 "
        "2026-01-01 2026-01-19 2026-02-16 2026-05-25 2026-06-19 2026-07-03 2026-09-07 "
        "2026-10-12 2026-11-11 2026-11-26 2026-12-25 "
        "2027-01-01 2027-01-18 2027-02-15 2027-05-31 2027-06-18 2027-07-05 2027-09-06 "
        "2027-10-11 2027-11-11 2027-11-25 2027-12-24 2027-12-31"
    ).split()
}


def is_bd(d: date) -> bool:
    return d.weekday() < 5 and d not in HOLIDAYS


def bd_between(a: date, b: date) -> int:
    sign, lo, hi = (1, a, b) if b >= a else (-1, b, a)
    count, d = 0, lo
    while d < hi:
        d += timedelta(days=1)
        count += is_bd(d)
    return sign * count


def bd_add(d: date, n: int) -> date:
    while n > 0:
        d += timedelta(days=1)
        n -= is_bd(d)
    return d


def oracle_rows(events: list[Event], dim: dict[str, tuple[str, str]], as_of: date) -> list[tuple]:
    visible = [e for e in events if e.ingested_at.date() <= as_of]
    payloads: dict[str, set] = defaultdict(set)
    for e in visible:
        payloads[e.event_id].add(e.payload)
    unique = {e.payload: e for e in visible if len(payloads[e.event_id]) == 1}
    by_key: dict[tuple[str, str], list[Event]] = defaultdict(list)
    for e in unique.values():
        by_key[(e.loan_id, e.milestone)].append(e)
    loans = sorted({loan for loan, _ in by_key})
    rows = []
    for loan in loans:
        dates: dict[str, date | None] = {}
        for m in (*MILESTONES, *TERMINALS):
            group = sorted(by_key.get((loan, m), []), key=lambda e: (e.event_time, e.event_id))
            value = None
            for e in group:
                value = e.milestone_date if e.action == "set" else None
            dates[m] = value
        stage = next((m for m in reversed(MILESTONES) if dates[m]), None)
        stage_date = dates[stage] if stage else None
        live = sorted((dates[t], t) for t in TERMINALS if dates[t])
        status = live[-1][1] if live else ("funded" if dates["funding"] else "active")
        days = None
        if status == "active" and stage_date:
            days = max(0, bd_between(stage_date, as_of))
        lags = [
            bd_between(dates[a], dates[b]) if dates[a] and dates[b] else None for a, b in LAG_PAIRS
        ]
        app = dates["application"]
        cycle = bd_between(app, dates["funding"]) if app and dates["funding"] else None
        due = bd_add(app, 3) if app else None
        breach = lags[0] > 3 if lags[0] is not None else None
        region, loan_type = dim.get(loan, (None, None))
        row = (
            loan, region, loan_type, status, stage, stage_date, days,
            *(dates[m] for m in (*MILESTONES, *TERMINALS)),
            *lags, cycle, due, breach,
        )  # fmt: skip
        assert len(row) == len(SNAPSHOT_COLUMNS)
        rows.append(row)
    return rows
