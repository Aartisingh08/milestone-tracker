from __future__ import annotations

import random
from datetime import date, timedelta

from helpers import ev
from milestone_tracker.asof import snapshot_as_known_at
from milestone_tracker.events import ingest
from milestone_tracker.model import SNAPSHOT_COLUMNS
from milestone_tracker.snapshot import compute_rows, reference_date, update_incremental
from oracle import oracle_rows


def approval_of(rows, loan="L1"):
    row = next(r for r in rows if r[0] == loan)
    d = dict(zip(SNAPSHOT_COLUMNS, row, strict=True))
    return d["approval_date"], d["stage"]


def reversal_events(reverse_ingested: str = "2026-06-12T10:00:00"):
    return [
        ev("E1", "L1", "application", "2026-06-01"),
        ev("E2", "L1", "underwriting", "2026-06-08"),
        ev("E3", "L1", "approval", "2026-06-10"),
        ev("E4", "L1", "approval", "2026-06-12", action="reverse", ingested=reverse_ingested),
        ev("E5", "L1", "approval", "2026-06-15"),
    ]


def test_reversed_and_reapproved_loan_through_time(con):
    ingest(con, reversal_events(), "a")
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 11))) == (
        date(2026, 6, 10),
        "approval",
    )
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 13))) == (None, "underwriting")
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 15))) == (
        date(2026, 6, 15),
        "approval",
    )
    update_incremental(con, ["L1"])
    assert approval_of(compute_rows(con, reference=reference_date(con))) == (
        date(2026, 6, 15),
        "approval",
    )


def test_a_reversal_ingested_late_is_invisible_until_it_arrives(con):
    ingest(con, reversal_events(reverse_ingested="2026-06-14T10:00:00"), "a")
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 13)))[0] == date(2026, 6, 10)
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 14)))[0] is None
    assert approval_of(snapshot_as_known_at(con, date(2026, 6, 16)))[0] == date(2026, 6, 15)


def test_days_in_stage_is_measured_to_the_as_of_date(con):
    ingest(con, [ev("E1", "L1", "application", "2026-06-01")], "a")
    rows = snapshot_as_known_at(con, date(2026, 6, 9))
    assert dict(zip(SNAPSHOT_COLUMNS, rows[0], strict=True))["days_in_stage"] == 6


def test_before_any_event_the_snapshot_is_empty(con):
    ingest(con, [ev("E1", "L1", "application", "2026-06-01")], "a")
    assert snapshot_as_known_at(con, date(2026, 5, 31)) == []


def test_as_of_after_the_last_ingestion_equals_the_current_snapshot(full_con):
    ref = reference_date(full_con)
    assert snapshot_as_known_at(full_con, ref) == compute_rows(full_con, reference=ref)


def test_as_known_at_matches_the_oracle_for_10_sampled_dates(full_con, full_data):
    dim = {loan: (region, kind) for loan, region, kind in full_data.loans}
    rng = random.Random(11)
    first, last = date(2026, 5, 6), date(2026, 12, 18)
    dates = sorted(rng.sample([first + timedelta(days=i) for i in range((last - first).days)], 10))
    for as_of in dates:
        got = snapshot_as_known_at(full_con, as_of)
        assert got == oracle_rows(full_data.events, dim, as_of), as_of
