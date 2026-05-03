from __future__ import annotations

from collections import Counter
from datetime import date, timedelta

import polars as pl

from milestone_tracker.calendar import get_calendar
from milestone_tracker.events import read_events
from milestone_tracker.generate import GeneratorConfig, generate, write_dataset
from milestone_tracker.model import SNAPSHOT_COLUMNS
from milestone_tracker.snapshot import read_snapshot


def test_same_seed_gives_identical_data_and_other_seed_differs():
    cfg = GeneratorConfig.scaled(60, seed=3)
    assert generate(cfg).batches == generate(cfg).batches
    assert generate(cfg).batches != generate(GeneratorConfig.scaled(60, seed=4)).batches


def test_shape_of_the_default_data_set(full_data):
    assert len(full_data.loans) == 3000
    assert len(full_data.batches) == 20
    assert 28_000 <= len(full_data.events) <= 31_000
    sizes = [len(b) for b in full_data.batches]
    assert max(sizes) - min(sizes) <= 1
    assert {r for _, r, _ in full_data.loans} == {"Northeast", "Southeast", "Midwest", "West"}
    assert {t for _, _, t in full_data.loans} == {"conventional", "FHA", "VA", "jumbo"}


def test_batches_are_cut_by_ingestion_time(full_data):
    for earlier, later in zip(full_data.batches, full_data.batches[1:], strict=False):
        assert max(e.ingested_at for e in earlier) <= min(e.ingested_at for e in later)


def test_applications_fall_in_the_window_on_business_days(full_data):
    cal = get_calendar()
    first_copies = {e.event_id: e for e in full_data.events if e.milestone == "application"}
    apps = [e.milestone_date for e in first_copies.values()]
    assert len(apps) == 3000
    assert min(apps) >= date(2026, 5, 1) and max(apps) <= date(2026, 10, 31)
    assert all(cal.is_business_day(d) for d in apps)


def test_outcome_shares_are_exact(full_con):
    counts = Counter(r[SNAPSHOT_COLUMNS.index("status")] for r in read_snapshot(full_con))
    assert counts["withdrawn"] == 240 and counts["denied"] == 150
    assert counts["funded"] == 2610


def test_planted_counts(full_data):
    assert len(full_data.planted.breach_loan_ids) == 40
    assert len(full_data.planted.conflict_event_ids) == 3
    by_id = Counter(e.event_id for e in full_data.events)
    payloads = {}
    for e in full_data.events:
        payloads.setdefault(e.event_id, set()).add(e.payload)
    conflicting = sorted(i for i, p in payloads.items() if len(p) > 1)
    assert conflicting == full_data.planted.conflict_event_ids
    exact = [i for i, p in payloads.items() if len(p) == 1 and by_id[i] > 1]
    assert 0.007 * 28_000 <= len(exact) <= 0.014 * 28_000


def test_late_share_and_reversal_count(full_data):
    late = [e for e in full_data.events if e.ingested_at - e.event_time > timedelta(days=1)]
    share = len(late) / len(full_data.events)
    assert 0.02 <= share <= 0.045
    reverses = list({e.event_id: e for e in full_data.events if e.action == "reverse"}.values())
    assert 35 <= len(reverses) <= 75
    assert len(reverses) == len(full_data.planted.reversed_loan_ids)


def test_parquet_files_round_trip(tmp_path, small_data):
    paths = write_dataset(small_data, tmp_path)
    assert [p.name for p in paths] == [f"batch_{i:02d}.parquet" for i in range(1, 6)]
    assert [read_events(p) for p in paths] == small_data.batches
    loans = pl.read_parquet(tmp_path / "loans.parquet")
    assert loans.columns == ["loan_id", "region", "loan_type"]
    assert loans.height == 50
