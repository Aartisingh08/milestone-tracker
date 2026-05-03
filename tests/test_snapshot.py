from __future__ import annotations

import random
from datetime import date

import pytest

from helpers import ev
from milestone_tracker.db import connect
from milestone_tracker.events import ingest, quarantined_ids
from milestone_tracker.model import SNAPSHOT_COLUMNS
from milestone_tracker.snapshot import (
    compute_rows,
    load_loans,
    read_snapshot,
    rebuild,
    reference_date,
    stage_counts,
    update_incremental,
)


def row_of(con, loan: str) -> dict:
    values = con.execute("SELECT * FROM snapshot WHERE loan_id = ?", [loan]).fetchone()
    return dict(zip(SNAPSHOT_COLUMNS, values, strict=True))


def load(con, events, batch="b"):
    result = ingest(con, events, batch)
    update_incremental(con, result.touched_loans)
    return result


def test_row_has_dates_lags_and_dimension(con):
    load_loans(con, [("L1", "West", "FHA")])
    load(
        con,
        [
            ev("E1", "L1", "application", "2026-06-01"),
            ev("E2", "L1", "disclosure", "2026-06-03"),
            ev("E3", "L1", "appraisal_ordered", "2026-06-08"),
            ev("E4", "L1", "appraisal_received", "2026-06-16"),
        ],
    )
    row = row_of(con, "L1")
    assert (row["region"], row["loan_type"]) == ("West", "FHA")
    assert row["application_date"] == date(2026, 6, 1)
    assert row["lag_application_to_disclosure"] == 2
    assert row["lag_disclosure_to_appraisal_ordered"] == 3
    assert row["lag_appraisal_ordered_to_appraisal_received"] == 6  # Jun 19 is a holiday
    assert row["lag_appraisal_received_to_underwriting"] is None
    assert (row["stage"], row["status"]) == ("appraisal_received", "active")
    assert row["disclosure_due_date"] == date(2026, 6, 4)
    assert row["disclosure_sla_breach"] is False


def test_days_in_stage_is_measured_to_the_latest_ingestion_date(con):
    load(con, [ev("E1", "L1", "application", "2026-06-01")])
    assert reference_date(con) == date(2026, 6, 1)
    assert row_of(con, "L1")["days_in_stage"] == 0
    load(con, [ev("E2", "L2", "application", "2026-06-10")])
    assert row_of(con, "L1")["days_in_stage"] == 7  # refreshed although L1 was not touched
    assert row_of(con, "L2")["days_in_stage"] == 0


def test_closed_loans_have_no_days_in_stage(con):
    load(
        con,
        [ev("E1", "L1", "application", "2026-06-01"), ev("E2", "L1", "withdrawn", "2026-06-03")],
    )
    load(con, [ev("E3", "L2", "application", "2026-06-20")])
    row = row_of(con, "L1")
    assert row["status"] == "withdrawn" and row["days_in_stage"] is None


@pytest.mark.parametrize(
    ("disclosed", "breach"),
    [("2026-09-09", False), ("2026-09-10", False), ("2026-09-11", True)],
)
def test_sla_flag_counts_business_days_over_labor_day(con, disclosed, breach):
    load(
        con,
        [ev("E1", "L1", "application", "2026-09-04"), ev("E2", "L1", "disclosure", disclosed)],
    )
    row = row_of(con, "L1")
    assert row["disclosure_sla_breach"] is breach
    assert row["disclosure_due_date"] == date(2026, 9, 10)


def test_sla_is_unknown_until_disclosure_arrives(con):
    load(con, [ev("E1", "L1", "application", "2026-09-04")])
    assert row_of(con, "L1")["disclosure_sla_breach"] is None


def test_application_to_funding_days(con):
    load(
        con,
        [ev("E1", "L1", "application", "2026-06-01"), ev("E2", "L1", "funding", "2026-07-01")],
    )
    assert row_of(con, "L1")["application_to_funding_days"] == 21  # 22 weekdays, Jun 19 off


def test_loan_with_only_quarantined_events_has_no_row(con):
    load(con, [ev("E1", "L1", "application", "2026-06-01")])
    load(con, [ev("E1", "L1", "application", "2026-06-02", at="2026-06-01T09:00:00")])
    assert con.execute("SELECT count(*) FROM snapshot").fetchone()[0] == 0


def test_exact_redeliveries_change_no_row(con, small_data):
    load_loans(con, small_data.loans)
    for i, batch in enumerate(small_data.batches):
        load(con, batch, f"b{i}")
    before = read_snapshot(con)
    for i, batch in enumerate(small_data.batches):
        load(con, batch, f"again{i}")
    assert read_snapshot(con) == before


def test_stage_counts_order_active_first_by_pipeline_position(con):
    load(
        con,
        [
            ev("E1", "L1", "application", "2026-06-01"),
            ev("E2", "L2", "approval", "2026-06-02"),
            ev("E3", "L3", "funding", "2026-06-03"),
        ],
    )
    assert stage_counts(con) == [
        ("active", "application", 1),
        ("active", "approval", 1),
        ("funded", "funding", 1),
    ]


def test_incremental_update_equals_full_rebuild_after_each_of_20_batches(full_data):
    con = connect()
    load_loans(con, full_data.loans)
    assert len(full_data.batches) == 20
    for i, batch in enumerate(full_data.batches):
        result = ingest(con, batch, f"batch_{i:02d}")
        refolded = update_incremental(con, result.touched_loans)
        assert refolded <= len(result.touched_loans)
        expected = compute_rows(con, reference=reference_date(con))
        assert read_snapshot(con) == expected, f"diverged after batch {i + 1}"
    stored = read_snapshot(con)
    assert rebuild(con) == len(stored)
    assert read_snapshot(con) == stored
    con.close()


def test_incremental_refolds_only_touched_loans(full_data):
    con = connect()
    load_loans(con, full_data.loans)
    for i, batch in enumerate(full_data.batches[:10]):
        update_incremental(con, ingest(con, batch, str(i)).touched_loans)
    nxt = ingest(con, full_data.batches[10], "10")
    touched = set(nxt.touched_loans)
    con.execute("UPDATE snapshot SET region = 'SENTINEL'")
    update_incremental(con, nxt.touched_loans)
    untouched = con.execute("SELECT count(*) FROM snapshot WHERE region = 'SENTINEL'").fetchone()[0]
    total = con.execute("SELECT count(*) FROM snapshot").fetchone()[0]
    assert 0 < len(touched) < total
    assert untouched == total - len(touched)
    con.close()


def _final_state(events, rng: random.Random, loans):
    con = connect()
    load_loans(con, loans)
    shuffled = list(events)
    rng.shuffle(shuffled)
    cuts = sorted(rng.sample(range(1, len(shuffled)), rng.randint(0, 5)))
    pieces = [shuffled[a:b] for a, b in zip([0, *cuts], [*cuts, len(shuffled)], strict=True)]
    for i, piece in enumerate(pieces):
        update_incremental(con, ingest(con, piece, f"p{i}").touched_loans)
    result = (read_snapshot(con), quarantined_ids(con))
    con.close()
    return result


def test_snapshot_is_independent_of_batching_and_order_over_200_trials(small_data):
    events = small_data.events
    baseline_con = connect()
    load_loans(baseline_con, small_data.loans)
    ingest(baseline_con, events, "all")
    rebuild(baseline_con)
    baseline = (read_snapshot(baseline_con), quarantined_ids(baseline_con))
    baseline_con.close()
    assert len(baseline[0]) >= 45
    assert len(baseline[1]) == len(small_data.planted.conflict_event_ids)
    for seed in range(200):
        assert _final_state(events, random.Random(seed), small_data.loans) == baseline, seed
