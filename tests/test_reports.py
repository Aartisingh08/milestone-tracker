from __future__ import annotations

from datetime import date
from statistics import median

import pytest

from helpers import ev
from milestone_tracker.events import ingest
from milestone_tracker.reports import (
    cycle_times,
    explain_loan,
    parse_month,
    sla_breaches,
    stage_aging,
)
from milestone_tracker.snapshot import load_loans, update_incremental


def test_breaches_report_exactly_the_planted_loans(full_con, full_data):
    rows = sla_breaches(full_con)
    assert len(rows) == 40
    assert sorted(r.loan_id for r in rows) == sorted(full_data.planted.breach_loan_ids)
    assert all(r.lag_days > 3 for r in rows)
    keys = [(r.application_date, r.loan_id) for r in rows]
    assert keys == sorted(keys)


def test_several_breaches_span_labor_day(full_con):
    spanning = [
        r
        for r in sla_breaches(full_con)
        if date(2026, 9, 2) <= r.application_date <= date(2026, 9, 4)
    ]
    assert len(spanning) >= 8
    assert all(r.due_date > date(2026, 9, 7) for r in spanning)
    assert all(r.disclosure_date > r.due_date for r in spanning)


def test_august_northeast_appraisal_is_the_slowest_cell(full_con):
    rows = stage_aging(full_con, date(2026, 8, 1))
    first = rows[0]
    assert (first.region, first.stage) == ("Northeast", "appraisal_ordered")
    assert all(first.median_days > r.median_days for r in rows[1:])
    others = [r for r in rows if r.stage == "appraisal_ordered" and r.region != "Northeast"]
    assert len(others) == 3
    assert first.median_days >= 1.8 * max(r.median_days for r in others)


def test_aging_matches_a_hand_computed_median_from_the_snapshot(full_con):
    lags = [
        r[0]
        for r in full_con.execute(
            "SELECT lag_appraisal_ordered_to_appraisal_received FROM snapshot "
            "WHERE region = 'Northeast' "
            "AND date_trunc('month', appraisal_ordered_date) = DATE '2026-08-01' "
            "AND lag_appraisal_ordered_to_appraisal_received IS NOT NULL"
        ).fetchall()
    ]
    row = next(
        r
        for r in stage_aging(full_con, date(2026, 8, 1))
        if (r.region, r.stage) == ("Northeast", "appraisal_ordered")
    )
    assert row.loans == len(lags)
    assert row.median_days == median(lags)


def test_other_months_show_no_northeast_backlog(full_con):
    rows = stage_aging(full_con, date(2026, 7, 1))
    appraisal = [r for r in rows if r.stage == "appraisal_ordered"]
    ne = next(r for r in appraisal if r.region == "Northeast")
    rest = max(r.median_days for r in appraisal if r.region != "Northeast")
    assert ne.median_days <= 1.3 * rest


def test_aging_is_sorted_slowest_first_with_stable_ties(full_con):
    rows = stage_aging(full_con, date(2026, 8, 1))
    keys = [(-r.median_days, -r.p90_days, r.region, r.stage) for r in rows]
    assert keys == sorted(keys)


def test_cycle_times_by_loan_type(full_con):
    rows = {r.loan_type: r for r in cycle_times(full_con)}
    assert list(rows) == ["FHA", "VA", "conventional", "jumbo"]
    assert rows["jumbo"].median_days > rows["conventional"].median_days
    assert (
        sum(r.loans for r in rows.values())
        == full_con.execute(
            "SELECT count(*) FROM snapshot WHERE status = 'funded' "
            "AND application_to_funding_days IS NOT NULL"
        ).fetchone()[0]
    )


def test_parse_month():
    assert parse_month("2026-08") == date(2026, 8, 1)
    with pytest.raises(ValueError, match="2026-08"):
        parse_month("August")


def test_explain_shows_the_reversed_approval(con):
    load_loans(con, [("L1", "West", "VA")])
    events = [
        ev("E1", "L1", "application", "2026-06-01"),
        ev("E2", "L1", "approval", "2026-06-10"),
        ev("E3", "L1", "approval", "2026-06-12", action="reverse"),
        ev("E4", "L1", "approval", "2026-06-15"),
        ev("E5", "L1", "closing", "2026-06-20"),
        ev("E5", "L1", "closing", "2026-06-21", at="2026-06-20T09:00:00"),
    ]
    update_incremental(con, ingest(con, [*events, events[0]], "a").touched_loans)
    info = explain_loan(con, "L1")
    notes = {(e.event_id, e.milestone_date.isoformat()): e.disposition for e in info.events}
    assert notes[("E1", "2026-06-01")] == "applied (final), 1 duplicate dropped"
    assert notes[("E2", "2026-06-10")] == "applied (superseded)"
    assert notes[("E3", "2026-06-12")] == "applied (superseded)"
    assert notes[("E4", "2026-06-15")] == "applied (final)"
    assert notes[("E5", "2026-06-20")].startswith("quarantined")
    assert notes[("E5", "2026-06-21")].startswith("quarantined")
    folded = {m: (d, s) for m, d, s in info.folded}
    assert folded["approval"] == (date(2026, 6, 15), "set")
    assert "closing" not in folded
    assert (info.region, info.loan_type, info.status) == ("West", "VA", "active")


def test_explain_a_reversed_loan_in_the_generated_data(full_con, full_data):
    loan = full_data.planted.reversed_loan_ids[0]
    info = explain_loan(full_con, loan)
    approvals = [e for e in info.events if e.milestone == "approval"]
    assert [e.action for e in approvals] == ["set", "reverse", "set"]
    assert approvals[-1].disposition.startswith("applied (final)")
    assert dict((m, s) for m, _, s in info.folded)["approval"] == "set"


def test_explain_unknown_loan_has_no_events(con):
    assert explain_loan(con, "NOPE").events == []


def test_every_aging_row_carries_the_requested_month(full_con):
    rows = stage_aging(full_con, date(2026, 8, 1))
    assert rows and {r.month for r in rows} == {date(2026, 8, 1)}
