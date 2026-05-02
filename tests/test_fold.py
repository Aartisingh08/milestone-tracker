from datetime import date

from helpers import ev
from milestone_tracker.fold import fold_loans, fold_milestone


def test_last_event_by_event_time_wins_regardless_of_list_order():
    early = ev("E1", "L1", "approval", "2026-06-10")
    late = ev("E2", "L1", "approval", "2026-06-15")
    assert fold_milestone([late, early]) == date(2026, 6, 15)
    assert fold_milestone([early, late]) == date(2026, 6, 15)


def test_event_id_breaks_ties_on_equal_event_time():
    a = ev("E1", "L1", "approval", "2026-06-10", at="2026-06-10T09:00:00")
    b = ev("E2", "L1", "approval", "2026-06-12", at="2026-06-10T09:00:00")
    assert fold_milestone([b, a]) == date(2026, 6, 12)


def test_reversal_clears_and_a_later_set_restores():
    s1 = ev("E1", "L1", "approval", "2026-06-10")
    rev = ev("E2", "L1", "approval", "2026-06-12", action="reverse")
    s2 = ev("E3", "L1", "approval", "2026-06-15")
    assert fold_milestone([s1, rev]) is None
    assert fold_milestone([s2, rev, s1]) == date(2026, 6, 15)


def test_stage_is_the_furthest_milestone_set_not_the_latest_arrival():
    events = [
        ev("E1", "L1", "application", "2026-06-01"),
        ev("E2", "L1", "disclosure", "2026-06-02"),
        ev("E3", "L1", "underwriting", "2026-06-20"),
        ev("E4", "L1", "appraisal_ordered", "2026-06-05", ingested="2026-07-01T00:00:00"),
    ]
    state = fold_loans(events)["L1"]
    assert state.stage == "underwriting"
    assert state.stage_date == date(2026, 6, 20)
    assert state.status == "active"


def test_reversing_the_furthest_milestone_steps_the_stage_back():
    events = [
        ev("E1", "L1", "underwriting", "2026-06-08"),
        ev("E2", "L1", "approval", "2026-06-10"),
        ev("E3", "L1", "approval", "2026-06-12", action="reverse"),
    ]
    state = fold_loans(events)["L1"]
    assert state.stage == "underwriting" and state.dates["approval"] is None


def test_terminal_states_and_funded_status():
    base = [ev("E1", "L1", "application", "2026-06-01"), ev("E2", "L1", "approval", "2026-06-20")]
    withdrawn = [*base, ev("E3", "L1", "withdrawn", "2026-06-25")]
    denied = [*base, ev("E4", "L1", "denied", "2026-06-26")]
    funded = [*base, ev("E5", "L1", "funding", "2026-07-30")]
    assert fold_loans(withdrawn)["L1"].status == "withdrawn"
    assert fold_loans(withdrawn)["L1"].stage == "approval"
    assert fold_loans(denied)["L1"].status == "denied"
    assert fold_loans(funded)["L1"].status == "funded"
    both = [*withdrawn, *denied]
    assert fold_loans(both)["L1"].status == "denied"  # denied (06-26) is later than withdrawn
    reversed_out = [*withdrawn, ev("E6", "L1", "withdrawn", "2026-06-26", action="reverse")]
    assert fold_loans(reversed_out)["L1"].status == "active"


def test_loans_fold_independently():
    states = fold_loans(
        [ev("E1", "L1", "application", "2026-06-01"), ev("E2", "L2", "funding", "2026-06-02")]
    )
    assert states["L1"].stage == "application" and states["L2"].status == "funded"
