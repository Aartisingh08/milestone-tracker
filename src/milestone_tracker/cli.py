"""Command line interface."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated

import duckdb
import typer
from rich import box
from rich.console import Console
from rich.table import Table

from milestone_tracker import __version__
from milestone_tracker.asof import snapshot_as_known_at
from milestone_tracker.db import connect
from milestone_tracker.events import quarantined_ids
from milestone_tracker.generate import GeneratorConfig, generate, write_dataset
from milestone_tracker.loader import load_directory, pending_batches
from milestone_tracker.model import MILESTONES, SNAPSHOT_COLUMNS
from milestone_tracker.reports import (
    cycle_times,
    explain_loan,
    parse_month,
    sla_breaches,
    stage_aging,
)
from milestone_tracker.snapshot import reference_date, stage_counts

app = typer.Typer(
    add_completion=False,
    pretty_exceptions_enable=False,
    no_args_is_help=True,
    help="Accumulating snapshot of mortgage origination milestones.",
)

DbOption = Annotated[Path, typer.Option("--db", help="DuckDB database file.")]
DataOption = Annotated[Path, typer.Option("--data", help="Directory of generated Parquet files.")]


def _console() -> Console:
    return Console(width=max(Console().width, 120))


@contextmanager
def _session(db: Path, *, create: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open the database for a command and close it however the command ends."""
    try:
        con = connect(db, create=create)
    except FileNotFoundError as exc:
        raise typer.BadParameter(f"no such database file: {db}", param_hint="--db") from exc
    try:
        yield con
    finally:
        con.close()


def _table(*columns: str, right: tuple[int, ...] = ()) -> Table:
    table = Table(box=box.SIMPLE_HEAD, pad_edge=False)
    for i, name in enumerate(columns):
        table.add_column(name, justify="right" if i in right else "left", overflow="fold")
    return table


def _fmt(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.1f}"
    if isinstance(value, datetime):
        return value.strftime("%m-%d %H:%M")
    return str(value)


def _version(show: bool) -> None:
    if show:
        typer.echo(f"milestone-tracker {__version__}")
        raise typer.Exit()


@app.callback()
def main(
    version: Annotated[
        bool, typer.Option("--version", callback=_version, is_eager=True, help="Show version.")
    ] = False,
) -> None:
    """Accumulating snapshot of mortgage origination milestones."""


@app.command("generate")
def generate_cmd(
    out: Annotated[Path, typer.Option("--out", help="Output directory.")] = Path("data"),
    seed: Annotated[int, typer.Option(help="Random seed.")] = GeneratorConfig.seed,
    loans: Annotated[int, typer.Option(help="Number of applications.")] = 3000,
    batches: Annotated[int, typer.Option(help="Number of event batches.")] = 20,
) -> None:
    """Write a seeded synthetic data set as Parquet."""
    config = GeneratorConfig.scaled(loans, seed=seed, n_batches=batches)
    data = generate(config)
    paths = write_dataset(data, out)
    console = _console()
    console.print(
        f"Wrote {len(data.loans)} loans and {len(data.events)} events "
        f"in {len(paths)} batches to {out}"
    )


@app.command("load")
def load_cmd(
    db: DbOption = Path("milestone-tracker.duckdb"),
    data: DataOption = Path("data"),
    batches: Annotated[int | None, typer.Option(help="Load at most this many batches.")] = None,
    rebuild: Annotated[
        bool, typer.Option("--rebuild", help="Rebuild the snapshot after each batch.")
    ] = False,
) -> None:
    """Ingest event batches and maintain the snapshot after each one."""
    if not Path(data).is_dir():
        raise typer.BadParameter(f"no such directory: {data}", param_hint="--data")
    with _session(db, create=True) as con:
        console = _console()
        table = _table("batch", "events", "dup dropped", "loans refolded", right=(1, 2, 3))
        for item in load_directory(con, data, max_batches=batches, full_rebuild=rebuild):
            r = item.ingest
            table.add_row(
                r.batch, str(r.received), str(r.duplicates_dropped), str(item.loans_refolded)
            )
        console.print(table)
        remaining = len(pending_batches(con, data))
        total = con.execute("SELECT count(*) FROM snapshot").fetchone()[0]
        console.print(f"{total} loans in the snapshot, {remaining} batches not loaded yet")


@app.command("snapshot")
def snapshot_cmd(
    db: DbOption = Path("milestone-tracker.duckdb"),
    as_known_at: Annotated[
        datetime | None,
        typer.Option("--as-known-at", formats=["%Y-%m-%d"], help="Show the snapshot as of a date."),
    ] = None,
) -> None:
    """Show the loans per stage, now or as known at a past date."""
    with _session(db) as con:
        console = _console()
        if as_known_at is None:
            counts = stage_counts(con)
            label = f"current snapshot, reference date {reference_date(con)}"
            quarantine = quarantined_ids(con)
        else:
            asof = as_known_at.date()
            rows = snapshot_as_known_at(con, asof)
            idx = {c: i for i, c in enumerate(SNAPSHOT_COLUMNS)}
            tally: dict[tuple[str, str], int] = {}
            for row in rows:
                key = (row[idx["status"]], row[idx["stage"]] or "(none)")
                tally[key] = tally.get(key, 0) + 1
            order = {m: i for i, m in enumerate(MILESTONES)}
            counts = [
                (s, g, n)
                for (s, g), n in sorted(
                    tally.items(),
                    key=lambda kv: (kv[0][0] != "active", kv[0][0], order.get(kv[0][1], -1)),
                )
            ]
            label = f"snapshot as known at {asof}"
            quarantine = quarantined_ids(con, asof)
        table = _table("status", "stage", "loans", right=(2,))
        for status, stage, n in counts:
            table.add_row(status, stage, str(n))
        console.print(label)
        console.print(table)
        shown = ", ".join(quarantine) if quarantine else "none"
        console.print(f"Quarantined event_ids ({len(quarantine)}): {shown}")


@app.command("aging")
def aging_cmd(
    month: Annotated[str, typer.Option(help="Month the stage was entered, e.g. 2026-08.")],
    db: DbOption = Path("milestone-tracker.duckdb"),
    top: Annotated[int, typer.Option(help="Rows to show (0 for all).")] = 12,
) -> None:
    """Business days spent in each stage by region, slowest first."""
    try:
        first = parse_month(month)
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--month") from exc
    with _session(db) as con:
        rows = stage_aging(con, first)
        table = _table("region", "stage", "month", "loans", "median", "p90", right=(3, 4, 5))
        for r in rows[: top or None]:
            table.add_row(
                r.region,
                r.stage,
                r.month.strftime("%Y-%m"),
                str(r.loans),
                _fmt(r.median_days),
                _fmt(r.p90_days),
            )
        console = _console()
        console.print(
            f"Business days in stage, stages entered in {month} ({len(rows)} region-stage cells)"
        )
        console.print(table)
        ctable = _table("loan type", "funded", "median", "p90", "mean", right=(1, 2, 3, 4))
        for c in cycle_times(con):
            ctable.add_row(
                c.loan_type, str(c.loans), _fmt(c.median_days), _fmt(c.p90_days), _fmt(c.mean_days)
            )
        console.print("Application to funding, business days")
        console.print(ctable)


@app.command("breaches")
def breaches_cmd(
    db: DbOption = Path("milestone-tracker.duckdb"),
    limit: Annotated[int, typer.Option(help="Rows to show (0 for all).")] = 10,
) -> None:
    """Loans whose disclosure missed the 3-business-day SLA."""
    with _session(db) as con:
        rows = sla_breaches(con)
        table = _table("loan", "region", "type", "applied", "due", "disclosed", "lag", right=(6,))
        for r in rows[: limit or None]:
            table.add_row(
                r.loan_id,
                _fmt(r.region),
                _fmt(r.loan_type),
                str(r.application_date),
                str(r.due_date),
                str(r.disclosure_date),
                str(r.lag_days),
            )
        console = _console()
        console.print(f"{len(rows)} loans breached the disclosure SLA")
        console.print(table)


@app.command("explain")
def explain_cmd(
    loan: Annotated[str, typer.Option("--loan", help="Loan id.")],
    db: DbOption = Path("milestone-tracker.duckdb"),
) -> None:
    """Show a loan's event history and the fold result per milestone."""
    with _session(db) as con:
        info = explain_loan(con, loan)
        if not info.events:
            typer.echo(f"no events for loan {loan}", err=True)
            raise typer.Exit(1)
        console = _console()
        console.print(
            f"Loan {info.loan_id}  {_fmt(info.region)}  {_fmt(info.loan_type)}  "
            f"status={_fmt(info.status)}  stage={_fmt(info.stage)}"
        )
        events = _table(
            "event", "milestone", "action", "date", "event time", "ingested", "disposition"
        )
        for e in info.events:
            events.add_row(
                e.event_id,
                e.milestone,
                e.action,
                str(e.milestone_date),
                _fmt(e.event_time),
                _fmt(e.ingested_at),
                e.disposition,
            )
        console.print(events)
        folded = _table("milestone", "result", "state")
        for milestone, value, state in info.folded:
            folded.add_row(milestone, _fmt(value), state)
        console.print("Fold result")
        console.print(folded)
