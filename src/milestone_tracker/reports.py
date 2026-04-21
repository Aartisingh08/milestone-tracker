"""Reports over the stored snapshot, plus the per-loan explanation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime

import duckdb

from milestone_tracker.events import Event
from milestone_tracker.fold import fold_milestone
from milestone_tracker.model import LAG_PAIRS, MILESTONES, TERMINALS, lag_column


@dataclass(frozen=True)
class AgingRow:
    region: str
    stage: str
    loans: int
    median_days: float
    p90_days: float
    month: date


@dataclass(frozen=True)
class CycleRow:
    loan_type: str
    loans: int
    median_days: float
    p90_days: float
    mean_days: float


@dataclass(frozen=True)
class BreachRow:
    loan_id: str
    region: str | None
    loan_type: str | None
    application_date: date
    due_date: date
    disclosure_date: date
    lag_days: int


def parse_month(text: str) -> date:
    try:
        return datetime.strptime(text, "%Y-%m").date()
    except ValueError as exc:
        raise ValueError(f"month must look like 2026-08, got {text!r}") from exc


def stage_aging(con: duckdb.DuckDBPyConnection, month: date) -> list[AgingRow]:
    """Business days spent in each stage, by region x stage x month, for one month.

    Only completed stages count: a loan contributes to stage S once the next milestone is
    set. The month is the month the loan entered the stage; the query takes one month and every
    row carries it. Slowest cells come first.
    """
    parts = [
        f"SELECT coalesce(region, 'Unknown') AS region, '{a}' AS stage, "
        f"{a}_date AS entered, {lag_column(a, b)} AS lag FROM snapshot"
        for a, b in LAG_PAIRS
    ]
    sql = (
        f"WITH stage_lags AS ({' UNION ALL '.join(parts)}) "
        "SELECT region, stage, count(*), quantile_cont(lag, 0.5), quantile_cont(lag, 0.9), "
        "CAST(date_trunc('month', entered) AS DATE) AS month "
        "FROM stage_lags WHERE lag IS NOT NULL AND date_trunc('month', entered) = ? "
        "GROUP BY region, stage, month ORDER BY 4 DESC, 5 DESC, region, stage"
    )
    return [AgingRow(*r) for r in con.execute(sql, [month]).fetchall()]


def cycle_times(con: duckdb.DuckDBPyConnection) -> list[CycleRow]:
    """Application-to-funding business days for funded loans, by loan type."""
    sql = (
        "SELECT coalesce(loan_type, 'Unknown'), count(*), quantile_cont(d, 0.5), "
        "quantile_cont(d, 0.9), avg(d) FROM "
        "(SELECT loan_type, application_to_funding_days AS d FROM snapshot "
        "WHERE application_to_funding_days IS NOT NULL) GROUP BY 1 ORDER BY 1"
    )
    return [CycleRow(*r) for r in con.execute(sql).fetchall()]


def sla_breaches(con: duckdb.DuckDBPyConnection) -> list[BreachRow]:
    """Loans whose disclosure went out more than 3 business days after the application."""
    lag = lag_column("application", "disclosure")
    sql = (
        f"SELECT loan_id, region, loan_type, application_date, disclosure_due_date, "
        f"disclosure_date, {lag} FROM snapshot WHERE disclosure_sla_breach "
        "ORDER BY application_date, loan_id"
    )
    return [BreachRow(*r) for r in con.execute(sql).fetchall()]


@dataclass(frozen=True)
class ExplainedEvent:
    event_id: str
    milestone: str
    action: str
    milestone_date: date
    event_time: datetime
    ingested_at: datetime
    copies: int
    disposition: str


@dataclass(frozen=True)
class Explanation:
    loan_id: str
    region: str | None
    loan_type: str | None
    status: str | None
    stage: str | None
    events: list[ExplainedEvent]
    folded: list[tuple[str, date | None, str]]


def explain_loan(con: duckdb.DuckDBPyConnection, loan_id: str) -> Explanation:
    """Every stored event for a loan, what happened to it, and the fold result per milestone."""
    dim = con.execute("SELECT region, loan_type FROM loans WHERE loan_id = ?", [loan_id]).fetchone()
    snap = con.execute("SELECT status, stage FROM snapshot WHERE loan_id = ?", [loan_id]).fetchone()
    rows = con.execute(
        "SELECT r.event_id, r.loan_id, r.milestone, r.action, r.milestone_date, r.event_time, "
        "r.ingested_at, r.copies, "
        "(SELECT count(*) FROM raw_events c WHERE c.event_id = r.event_id) AS payloads "
        "FROM raw_events r WHERE r.event_id IN "
        "(SELECT event_id FROM raw_events WHERE loan_id = ?) "
        "ORDER BY r.event_time, r.event_id, r.milestone_date",
        [loan_id],
    ).fetchall()
    clean: dict[str, list[tuple[Event, int]]] = {}
    for row in rows:
        if row[8] == 1 and row[1] == loan_id:
            clean.setdefault(row[2], []).append((Event(*row[:7]), row[7]))
    winners = {}
    for milestone, group in clean.items():
        last = max(group, key=lambda item: (item[0].event_time, item[0].event_id))[0]
        winners[milestone] = last.event_id
    events = []
    for row in rows:
        event_id, owner, milestone, action, mdate, etime, itime, copies, payloads = row
        if payloads > 1:
            disposition = "quarantined (conflicting copies)"
        elif owner != loan_id:
            continue
        elif winners.get(milestone) == event_id:
            disposition = "applied (final)"
        else:
            disposition = "applied (superseded)"
        if copies > 1 and payloads == 1:
            disposition += f", {copies - 1} duplicate dropped"
        events.append(
            ExplainedEvent(event_id, milestone, action, mdate, etime, itime, copies, disposition)
        )
    folded = []
    for milestone in (*MILESTONES, *TERMINALS):
        group = [e for e, _ in clean.get(milestone, [])]
        if not group:
            continue
        value = fold_milestone(group)
        folded.append((milestone, value, "set" if value else "reversed (unset)"))
    return Explanation(
        loan_id=loan_id,
        region=dim[0] if dim else None,
        loan_type=dim[1] if dim else None,
        status=snap[0] if snap else None,
        stage=snap[1] if snap else None,
        events=events,
        folded=folded,
    )
