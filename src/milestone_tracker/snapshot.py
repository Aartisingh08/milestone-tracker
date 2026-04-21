"""The accumulating snapshot: one row per loan, built by folding its events.

`compute_rows` is the single definition of a snapshot row. The stored table is maintained
two ways that must agree: `update_incremental` re-folds only the loans a batch touched, and
`rebuild` re-folds everything. `days_in_stage` is measured against a reference date, which is
the latest ingestion date in the store (a data clock, never the wall clock); when a batch
moves it, the open loans that were not re-folded are refreshed by arithmetic on their stored
stage date.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import date

import duckdb

from milestone_tracker.calendar import BusinessCalendar, get_calendar
from milestone_tracker.events import clean_events
from milestone_tracker.fold import LoanState, fold_loans
from milestone_tracker.model import (
    LAG_PAIRS,
    MILESTONES,
    SLA_DISCLOSURE_DAYS,
    SNAPSHOT_COLUMNS,
    TERMINALS,
)

Row = tuple


def reference_date(con: duckdb.DuckDBPyConnection) -> date | None:
    """Latest ingestion date across all stored events."""
    value = con.execute("SELECT max(ingested_at)::DATE FROM raw_events").fetchone()[0]
    return value


def load_loans(con: duckdb.DuckDBPyConnection, loans: Sequence[tuple[str, str, str]]) -> None:
    """Replace the loan dimension (loan_id, region, loan_type)."""
    con.execute("DELETE FROM loans")
    for start in range(0, len(loans), 500):
        part = loans[start : start + 500]
        marks = ",".join(["(?, ?, ?)"] * len(part))
        con.execute(f"INSERT INTO loans VALUES {marks}", [v for row in part for v in row])


def _loan_dimension(con: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, str]]:
    return {r[0]: (r[1], r[2]) for r in con.execute("SELECT * FROM loans").fetchall()}


def build_row(
    state: LoanState,
    region: str | None,
    loan_type: str | None,
    reference: date | None,
    cal: BusinessCalendar,
) -> Row:
    dates = state.dates
    stage, stage_date, status = state.stage, state.stage_date, state.status
    days_in_stage = None
    if status == "active" and stage_date is not None and reference is not None:
        days_in_stage = max(0, cal.business_days_between(stage_date, reference))
    lags = []
    for a, b in LAG_PAIRS:
        da, db = dates.get(a), dates.get(b)
        lags.append(cal.business_days_between(da, db) if da and db else None)
    app, disc, fund = dates.get("application"), dates.get("disclosure"), dates.get("funding")
    cycle = cal.business_days_between(app, fund) if app and fund else None
    due = cal.add_business_days(app, SLA_DISCLOSURE_DAYS) if app else None
    breach = lags[0] > SLA_DISCLOSURE_DAYS if lags[0] is not None and disc else None
    return (
        state.loan_id,
        region,
        loan_type,
        status,
        stage,
        stage_date,
        days_in_stage,
        *(dates.get(m) for m in (*MILESTONES, *TERMINALS)),
        *lags,
        cycle,
        due,
        breach,
    )


def compute_rows(
    con: duckdb.DuckDBPyConnection,
    loans: Collection[str] | None = None,
    ingested_by: date | None = None,
    reference: date | None = None,
) -> list[Row]:
    """Fold clean events into snapshot rows, ordered by loan_id.

    `ingested_by` limits the events to those ingested on or before that date;
    `reference` is the date `days_in_stage` is measured to.
    """
    cal = get_calendar()
    states = fold_loans(clean_events(con, loans, ingested_by))
    dim = _loan_dimension(con)
    rows = []
    for loan_id in sorted(states):
        region, loan_type = dim.get(loan_id, (None, None))
        rows.append(build_row(states[loan_id], region, loan_type, reference, cal))
    return rows


def _insert_rows(con: duckdb.DuckDBPyConnection, rows: Sequence[Row]) -> None:
    width = len(SNAPSHOT_COLUMNS)
    for start in range(0, len(rows), 100):
        part = rows[start : start + 100]
        marks = ",".join(["(" + ",".join(["?"] * width) + ")"] * len(part))
        con.execute(
            f"INSERT INTO snapshot ({', '.join(SNAPSHOT_COLUMNS)}) VALUES {marks}",
            [v for row in part for v in row],
        )


def rebuild(con: duckdb.DuckDBPyConnection) -> int:
    """Throw the snapshot away and fold every loan again."""
    reference = reference_date(con)
    rows = compute_rows(con, reference=reference)
    con.execute("DELETE FROM snapshot")
    _insert_rows(con, rows)
    return len(rows)


def update_incremental(con: duckdb.DuckDBPyConnection, touched: Collection[str]) -> int:
    """Re-fold only `touched` loans, then refresh days in stage for the rest."""
    reference = reference_date(con)
    rows = compute_rows(con, loans=touched, reference=reference)
    if touched:
        con.execute("DELETE FROM snapshot WHERE list_contains(?, loan_id)", [sorted(touched)])
    _insert_rows(con, rows)
    refresh_days_in_stage(con, reference)
    return len(rows)


def refresh_days_in_stage(con: duckdb.DuckDBPyConnection, reference: date | None) -> None:
    """Recompute days in stage for open loans from their stored stage date."""
    if reference is None:
        return
    con.execute(
        "UPDATE snapshot SET days_in_stage = greatest(0, "
        "(SELECT business_day_count FROM dim_date WHERE day = ?) - "
        "(SELECT business_day_count FROM dim_date WHERE day = snapshot.stage_date)) "
        "WHERE status = 'active' AND stage_date IS NOT NULL",
        [reference],
    )


def read_snapshot(con: duckdb.DuckDBPyConnection) -> list[Row]:
    cols = ", ".join(SNAPSHOT_COLUMNS)
    return con.execute(f"SELECT {cols} FROM snapshot ORDER BY loan_id").fetchall()


def stage_counts(con: duckdb.DuckDBPyConnection) -> list[tuple[str, str, int]]:
    """(status, stage, loans) ordered by pipeline position."""
    order = {m: i for i, m in enumerate(MILESTONES)}
    rows = con.execute(
        "SELECT status, coalesce(stage, '(none)'), count(*) FROM snapshot "
        "GROUP BY ALL ORDER BY 1, 2"
    ).fetchall()
    return sorted(rows, key=lambda r: (r[0] != "active", r[0], order.get(r[1], -1), r[1]))


__all__ = [
    "build_row",
    "compute_rows",
    "load_loans",
    "read_snapshot",
    "rebuild",
    "reference_date",
    "refresh_days_in_stage",
    "stage_counts",
    "update_incremental",
]
