"""Load a generated data directory into the database, batch by batch."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb
import polars as pl

from milestone_tracker.events import IngestResult, ingest, read_events
from milestone_tracker.snapshot import load_loans, rebuild, update_incremental


@dataclass(frozen=True)
class LoadedBatch:
    ingest: IngestResult
    loans_refolded: int


def pending_batches(con: duckdb.DuckDBPyConnection, data_dir: Path | str) -> list[Path]:
    done = {r[0] for r in con.execute("SELECT name FROM batches").fetchall()}
    return [p for p in sorted(Path(data_dir).glob("batch_*.parquet")) if p.name not in done]


def load_directory(
    con: duckdb.DuckDBPyConnection,
    data_dir: Path | str,
    max_batches: int | None = None,
    full_rebuild: bool = False,
) -> list[LoadedBatch]:
    """Ingest the next unloaded batches, updating the snapshot after each one.

    Each batch and its snapshot update commit together or not at all.

    With `full_rebuild` the snapshot is rebuilt from scratch after each batch instead of
    being maintained incrementally.
    """
    loans_path = Path(data_dir) / "loans.parquet"
    if loans_path.exists():
        frame = pl.read_parquet(loans_path)
        load_loans(con, [tuple(r) for r in frame.select("loan_id", "region", "loan_type").rows()])
    results = []
    for path in pending_batches(con, data_dir)[:max_batches]:
        events = read_events(path)
        # One transaction per batch: the batch is recorded only if the snapshot update
        # succeeds, so a failure leaves the store and the snapshot as they were.
        con.begin()
        try:
            result = ingest(con, events, path.name)
            refolded = (
                rebuild(con) if full_rebuild else update_incremental(con, result.touched_loans)
            )
        except BaseException:
            con.rollback()
            raise
        con.commit()
        results.append(LoadedBatch(result, refolded))
    return results
