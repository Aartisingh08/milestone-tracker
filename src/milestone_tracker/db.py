"""DuckDB connection and schema."""

from __future__ import annotations

from pathlib import Path

import duckdb

from milestone_tracker.calendar import get_calendar
from milestone_tracker.model import LAG_COLUMNS, MILESTONES, TERMINALS

SNAPSHOT_DDL = (
    "CREATE TABLE IF NOT EXISTS snapshot ("
    "loan_id VARCHAR PRIMARY KEY, region VARCHAR, loan_type VARCHAR, status VARCHAR, "
    "stage VARCHAR, stage_date DATE, days_in_stage INTEGER, "
    + ", ".join(f"{m}_date DATE" for m in (*MILESTONES, *TERMINALS))
    + ", "
    + ", ".join(f"{c} INTEGER" for c in LAG_COLUMNS)
    + ", application_to_funding_days INTEGER, disclosure_due_date DATE, "
    "disclosure_sla_breach BOOLEAN)"
)

DDL = (
    "CREATE TABLE IF NOT EXISTS raw_events ("
    "event_id VARCHAR, loan_id VARCHAR, milestone VARCHAR, action VARCHAR, "
    "milestone_date DATE, event_time TIMESTAMP, ingested_at TIMESTAMP, copies INTEGER, "
    "PRIMARY KEY (event_id, loan_id, milestone, action, milestone_date, event_time))",
    "CREATE TABLE IF NOT EXISTS batches (name VARCHAR PRIMARY KEY, events INTEGER)",
    "CREATE TABLE IF NOT EXISTS loans ("
    "loan_id VARCHAR PRIMARY KEY, region VARCHAR, loan_type VARCHAR)",
    "CREATE TABLE IF NOT EXISTS dim_date ("
    "day DATE PRIMARY KEY, year INTEGER, month INTEGER, iso_weekday INTEGER, "
    "is_weekend BOOLEAN, is_holiday BOOLEAN, holiday_name VARCHAR, "
    "is_business_day BOOLEAN, business_day_count INTEGER)",
    SNAPSHOT_DDL,
)


def connect(path: str | Path = ":memory:", *, create: bool = True) -> duckdb.DuckDBPyConnection:
    """Open (and initialise, if new) a database.

    With create=False a file that does not exist raises FileNotFoundError instead of
    being created empty.
    """
    if not create and str(path) != ":memory:" and not Path(path).is_file():
        raise FileNotFoundError(f"no such database: {path}")
    con = duckdb.connect(str(path))
    for statement in DDL:
        con.execute(statement)
    if con.execute("SELECT count(*) FROM dim_date").fetchone()[0] == 0:
        load_date_dimension(con)
    return con


def load_date_dimension(con: duckdb.DuckDBPyConnection) -> None:
    rows = get_calendar().date_dimension()
    chunk = 500
    for start in range(0, len(rows), chunk):
        part = rows[start : start + chunk]
        marks = ",".join(["(?, ?, ?, ?, ?, ?, ?, ?, ?)"] * len(part))
        params: list = []
        for r in part:
            params.extend(
                [
                    r.day,
                    r.year,
                    r.month,
                    r.iso_weekday,
                    r.is_weekend,
                    r.is_holiday,
                    r.holiday_name,
                    r.is_business_day,
                    r.business_day_count,
                ]
            )
        con.execute(f"INSERT INTO dim_date VALUES {marks}", params)
