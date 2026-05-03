import pytest

from helpers import ev
from milestone_tracker import loader
from milestone_tracker.db import connect
from milestone_tracker.events import events_to_frame
from milestone_tracker.loader import load_directory, pending_batches


def _write(tmp_path, name, events):
    events_to_frame(events).write_parquet(tmp_path / name)


def test_out_of_range_batch_is_rejected_before_anything_is_stored(tmp_path):
    _write(tmp_path, "batch_00.parquet", [ev("E1", "L1", "application", "2028-01-04")])
    con = connect()
    with pytest.raises(ValueError, match="outside the calendar range"):
        load_directory(con, tmp_path)
    for table in ("raw_events", "batches", "snapshot"):
        assert con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0


def test_failed_snapshot_update_leaves_the_batch_unloaded(tmp_path, monkeypatch):
    _write(tmp_path, "batch_00.parquet", [ev("E1", "L1", "application", "2026-06-01")])
    con = connect()

    def boom(*_args, **_kwargs):
        raise RuntimeError("snapshot update failed")

    with monkeypatch.context() as patch:
        patch.setattr(loader, "update_incremental", boom)
        with pytest.raises(RuntimeError):
            load_directory(con, tmp_path)
    for table in ("raw_events", "batches", "snapshot"):
        assert con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    assert [p.name for p in pending_batches(con, tmp_path)] == ["batch_00.parquet"]

    loaded = load_directory(con, tmp_path)
    assert len(loaded) == 1
    assert con.execute("SELECT count(*) FROM snapshot").fetchone()[0] == 1
    assert pending_batches(con, tmp_path) == []
