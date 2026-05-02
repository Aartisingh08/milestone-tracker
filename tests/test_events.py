from datetime import datetime

import polars as pl
import pytest

from helpers import ev
from milestone_tracker.events import (
    EventValidationError,
    clean_events,
    events_to_frame,
    ingest,
    quarantined,
    quarantined_ids,
    read_events,
    validate_event,
)


def test_exact_redelivery_is_dropped_and_counted(con):
    first = ev("E1", "L1", "application", "2026-06-01")
    again = ev("E1", "L1", "application", "2026-06-01", ingested="2026-06-03T10:00:00")
    r1 = ingest(con, [first], "a")
    r2 = ingest(con, [again], "b")
    assert (r1.new_payloads, r1.duplicates_dropped) == (1, 0)
    assert (r2.new_payloads, r2.duplicates_dropped) == (0, 1)
    assert clean_events(con) == [first]
    assert con.execute("SELECT copies FROM raw_events").fetchone()[0] == 2


def test_redelivery_inside_one_batch_is_dropped(con):
    e = ev("E1", "L1", "application", "2026-06-01")
    result = ingest(con, [e, e, e], "a")
    assert (result.received, result.new_payloads, result.duplicates_dropped) == (3, 1, 2)


def test_earliest_ingestion_time_is_kept_whatever_the_arrival_order(con):
    early = ev("E1", "L1", "application", "2026-06-01", ingested="2026-06-01T10:00:00")
    late = ev("E1", "L1", "application", "2026-06-01", ingested="2026-06-09T10:00:00")
    ingest(con, [late], "a")
    ingest(con, [early], "b")
    assert clean_events(con)[0].ingested_at == datetime(2026, 6, 1, 10)


def test_conflicting_payloads_quarantine_every_copy(con):
    a = ev("E1", "L1", "clear_to_close", "2026-06-20")
    b = ev("E1", "L1", "clear_to_close", "2026-06-22", at="2026-06-20T09:00:00")
    other = ev("E2", "L1", "closing", "2026-06-25")
    ingest(con, [a, other], "a")
    assert [e.event_id for e in clean_events(con)] == ["E1", "E2"]
    result = ingest(con, [b], "b")
    assert result.touched_loans == ("L1",)
    assert [e.event_id for e in clean_events(con)] == ["E2"]
    assert sorted(e.milestone_date for e in quarantined(con)) == sorted(
        [a.milestone_date, b.milestone_date]
    )


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_quarantine_does_not_depend_on_arrival_order(con, order):
    copies = [
        ev("E1", "L1", "closing", "2026-06-20"),
        ev("E1", "L1", "closing", "2026-06-21", at="2026-06-20T09:00:00"),
    ]
    for step, i in enumerate(order):
        ingest(con, [copies[i]], f"b{step}")
    assert quarantined_ids(con) == ["E1"]
    assert clean_events(con) == []


def test_conflicting_copy_with_another_loan_touches_both_loans(con):
    ingest(con, [ev("E1", "L1", "closing", "2026-06-20")], "a")
    result = ingest(con, [ev("E1", "L2", "closing", "2026-06-20")], "b")
    assert result.touched_loans == ("L1", "L2")
    assert clean_events(con) == []


def test_ingested_by_hides_later_arrivals_and_conflicts(con):
    ingest(
        con,
        [
            ev("E1", "L1", "closing", "2026-06-20", ingested="2026-06-20T10:00:00"),
            ev("E1", "L1", "closing", "2026-06-21", at="2026-06-20T09:00:00",
               ingested="2026-06-24T10:00:00"),
        ],
        "a",
    )  # fmt: skip
    from datetime import date

    assert len(clean_events(con, ingested_by=date(2026, 6, 22))) == 1
    assert clean_events(con, ingested_by=date(2026, 6, 24)) == []
    assert quarantined_ids(con, date(2026, 6, 22)) == []


@pytest.mark.parametrize(
    "bad",
    [
        {"milestone": "launch"},
        {"action": "delete"},
        {"event_id": ""},
        {"loan_id": ""},
    ],
)
def test_validation_rejects_bad_rows(bad):
    from dataclasses import replace

    with pytest.raises(EventValidationError):
        validate_event(replace(ev("E1", "L1", "application", "2026-06-01"), **bad))


def test_parquet_round_trip_and_schema_checks(tmp_path):
    events = [ev("E1", "L1", "application", "2026-06-01"), ev("E2", "L1", "funding", "2026-07-30")]
    path = tmp_path / "b.parquet"
    events_to_frame(events).write_parquet(path)
    assert read_events(path) == events

    wrong = tmp_path / "wrong.parquet"
    events_to_frame(events).drop("action").write_parquet(wrong)
    with pytest.raises(EventValidationError, match="missing columns"):
        read_events(wrong)

    typed = tmp_path / "typed.parquet"
    events_to_frame(events).with_columns(pl.col("milestone_date").cast(pl.String)).write_parquet(
        typed
    )
    with pytest.raises(EventValidationError, match="expected"):
        read_events(typed)

    nulls = tmp_path / "nulls.parquet"
    events_to_frame(events).with_columns(
        pl.when(pl.col("event_id") == "E2").then(None).otherwise(pl.col("loan_id")).alias("loan_id")
    ).write_parquet(nulls)
    with pytest.raises(EventValidationError, match="null"):
        read_events(nulls)


@pytest.mark.parametrize(
    ("day", "ingested"),
    [
        ("2028-01-04", None),
        ("2024-12-31", None),
        ("2026-06-01", "2028-01-03T10:00:00"),
        ("2026-06-01", "2024-12-31T10:00:00"),
    ],
)
def test_dates_outside_the_calendar_are_rejected(con, day, ingested):
    bad = ev("E1", "L1", "application", day, ingested=ingested)
    with pytest.raises(EventValidationError, match="outside the calendar range"):
        validate_event(bad)
    with pytest.raises(EventValidationError):
        ingest(con, [bad], "a")
    assert con.execute("SELECT count(*) FROM raw_events").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM batches").fetchone()[0] == 0


def test_event_time_outside_the_calendar_is_rejected():
    bad = ev("E1", "L1", "application", "2027-12-31", at="2028-01-01T00:30:00")
    with pytest.raises(EventValidationError, match="event_time"):
        validate_event(bad)
