"""Reconstruct the snapshot as it was known on a past date.

Only events ingested on or before the date are visible, and `days_in_stage` is measured to
that date. Conflicts are detected over what was visible then, so an event that was only
quarantined later still counts on earlier dates. The loan dimension (region, loan type) is
not versioned and always comes from the current `loans` table.
"""

from __future__ import annotations

from datetime import date

import duckdb

from milestone_tracker.snapshot import Row, compute_rows


def snapshot_as_known_at(con: duckdb.DuckDBPyConnection, as_of: date) -> list[Row]:
    return compute_rows(con, ingested_by=as_of, reference=as_of)
