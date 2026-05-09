# milestone-tracker

[![CI](https://github.com/Aartisingh08/milestone-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/Aartisingh08/milestone-tracker/actions/workflows/ci.yml)

![milestone-tracker](assets/hero.png)

milestone-tracker builds an accumulating-snapshot fact table for mortgage origination with Python and DuckDB. Each loan is one row with a date per milestone, business-day lags between milestones, days in the current stage and a disclosure SLA flag. The row is a fold over the loan's milestone events in event-time order, so late, duplicated and reversed events land in the same row whatever order and batching they arrive in. The snapshot can be maintained incrementally, rebuilt in full, or reconstructed as it was known on a past date. All data is synthetic and produced by a seeded generator in this repository.

## The problem

A lender's operations team tracks each application through nine milestones: application, disclosure, appraisal ordered, appraisal received, underwriting, approval, clear to close, closing and funding. The origination system exports these events late, sometimes twice, out of order, and sometimes reversed (an approval rescinded, then granted again). A pipeline table where the latest arrival wins puts loans in the wrong stage, miscounts disclosure SLA breaches (the SLA is three business days, and holidays such as Labor Day move the deadline) and cannot show what the pipeline looked like at last Friday's meeting.

## How it works

```mermaid
flowchart LR
    SRC["Origination system<br/>milestone events (Parquet batches)"] --> ING["Ingest<br/>drop exact redeliveries,<br/>quarantine conflicting event_ids"]
    ING --> RAW[("raw_events<br/>one row per payload,<br/>earliest ingested_at")]
    RAW --> FOLD["Fold per loan and milestone<br/>ordered by event_time, event_id"]
    CAL["Business-day calendar<br/>US federal holidays"] --> SNAP
    FOLD --> SNAP[("snapshot<br/>one row per loan")]
    ING -- "touched loans" --> INC["Incremental update"]
    INC --> FOLD
    FULL["Full rebuild"] --> FOLD
    RAW -- "ingested_at <= D" --> ASOF["As-known-at snapshot"]
    ASOF --> FOLD
    SNAP --> REP["Reports<br/>stage aging, cycle time, SLA breaches, explain"]
```

* `milestone_tracker.events` stores every distinct payload once, keeping its earliest ingestion time. An event_id that arrives with two different payloads is quarantined in full.
* `milestone_tracker.fold` applies each milestone's events in `(event_time, event_id)` order: `set` stores the date, `reverse` clears it. The current stage is the furthest milestone set; `withdrawn` and `denied` are terminal.
* `milestone_tracker.snapshot` turns the fold into a row and maintains the table, either re-folding only the loans a batch touched or rebuilding everything.
* `milestone_tracker.asof` runs the same fold over events ingested on or before a date.
* `milestone_tracker.calendar` generates 2025-2027 federal holidays by rule and does business-day arithmetic.

## Quick start

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"

milestone-tracker generate --out data            # 3,000 loans, 20 Parquet batches
milestone-tracker load --db milestone-tracker.duckdb --data data
milestone-tracker snapshot --db milestone-tracker.duckdb
milestone-tracker snapshot --as-known-at 2026-08-14
milestone-tracker aging --month 2026-08
milestone-tracker breaches
milestone-tracker explain --loan L000073
pytest -q
```

`load --batches N` ingests only the next N batches (run it again for the rest), and `load --rebuild` rebuilds the snapshot after every batch instead of updating it incrementally. All commands take `--db` (default `milestone-tracker.duckdb`); every command except `load` fails with an error, instead of creating an empty file, when that path does not exist.

## Example output

The generator wrote 3,000 loans and 29,463 events in 20 batches, and `load` folded them in batch by batch (the last column is how many loans each batch re-folded):

```text
$ milestone-tracker load --db milestone-tracker.duckdb --data data
 batch              events   dup dropped   loans refolded
 ────────────────────────────────────────────────────────
 batch_01.parquet     1474            11              358
 batch_02.parquet     1474            14              557
 batch_03.parquet     1474             8              686
 ...
 batch_20.parquet     1473            14              401

3000 loans in the snapshot, 0 batches not loaded yet
```

Northeast appraisals ordered in August 2026 take twice as long as the same stage elsewhere (median 10 business days against 5):

```text
$ milestone-tracker aging --month 2026-08 --top 6
Business days in stage, stages entered in 2026-08 (32 region-stage cells)

 region      stage               month     loans   median    p90
 ───────────────────────────────────────────────────────────────
 Northeast   appraisal_ordered   2026-08     135     10.0   16.0
 Southeast   underwriting        2026-08     134      6.0   11.0
 West        underwriting        2026-08      99      6.0   10.0
 Midwest     underwriting        2026-08     114      5.0   10.7
 Northeast   underwriting        2026-08      96      5.0   10.0
 Southeast   approval            2026-08     117      5.0   10.0

Application to funding, business days

 loan type      funded   median    p90   mean
 ────────────────────────────────────────────
 FHA               536     33.0   41.0   33.0
 VA                322     30.0   39.0   30.6
 conventional     1427     27.0   35.0   27.8
 jumbo             325     34.0   43.0   35.0
```

The disclosure SLA breach list (exactly the 40 loans planted by the generator; the first five shown):

```text
$ milestone-tracker breaches --limit 5
40 loans breached the disclosure SLA

 loan      region      type           applied      due          disclosed    lag
 ───────────────────────────────────────────────────────────────────────────────
 L000854   Northeast   conventional   2026-05-12   2026-05-15   2026-05-21     7
 L001831   Midwest     conventional   2026-05-20   2026-05-26   2026-06-02     8
 L000468   Northeast   VA             2026-05-22   2026-05-28   2026-06-04     8
 L000846   Southeast   VA             2026-05-22   2026-05-28   2026-06-01     5
 L000407   Northeast   VA             2026-06-02   2026-06-05   2026-06-11     7
```

`explain` for a loan whose approval was reversed and granted again, and whose closing date was first entered as an estimate and corrected:

```text
$ milestone-tracker explain --loan L000073
Loan L000073  Southeast  conventional  status=funded  stage=funding

 event      milestone            action    date         event time    ingested      disposition
 ───────────────────────────────────────────────────────────────────────────────────────────────────────
 E0000694   application          set       2026-08-13   08-13 16:25   08-13 19:56   applied (final)
 E0000695   disclosure           set       2026-08-18   08-18 08:17   08-18 08:54   applied (final)
 E0000696   appraisal_ordered    set       2026-08-20   08-20 10:42   08-20 13:23   applied (final)
 E0000697   appraisal_received   set       2026-08-25   08-25 08:11   08-25 11:23   applied (final)
 E0000698   underwriting         set       2026-08-26   08-26 13:46   08-26 16:34   applied (final)
 E0000699   approval             set       2026-09-14   09-14 11:11   09-14 11:40   applied (superseded)
 E0000700   approval             reverse   2026-09-15   09-15 10:34   09-15 13:27   applied (superseded)
 E0000701   approval             set       2026-09-17   09-17 11:36   09-17 12:13   applied (final)
 E0000702   clear_to_close       set       2026-09-22   09-22 11:56   09-22 14:52   applied (final)
 E0000703   closing              set       2026-09-30   10-01 14:49   10-01 16:38   applied (superseded)
 E0000704   closing              set       2026-10-01   10-01 15:16   10-01 17:51   applied (final)
 E0000705   funding              set       2026-10-06   10-06 16:53   10-06 16:59   applied (final)

Fold result

 milestone            result       state
 ───────────────────────────────────────
 application          2026-08-13   set
 disclosure           2026-08-18   set
 appraisal_ordered    2026-08-20   set
 appraisal_received   2026-08-25   set
 underwriting         2026-08-26   set
 approval             2026-09-17   set
 clear_to_close       2026-09-22   set
 closing              2026-10-01   set
 funding              2026-10-06   set
```

## Design decisions

* **The snapshot is a fold, not "latest arrival wins".** Events for one loan and milestone are sorted by `(event_time, event_id)` and the last one decides, so a late `set` that was issued before a `reverse` cannot undo it. The cost is that a late event can rewrite history, which is why incremental maintenance re-folds the whole loan instead of patching a field.
* **Duplicates and conflicts are decided by payload, not arrival.** The raw store has one row per distinct payload and keeps the earliest `ingested_at` among its copies. An event_id with two payloads quarantines both, including a copy already folded in an earlier batch, so the result is the same under any batching. The cost is that a conflict removes the event entirely until someone resolves it; the quarantine is listed by `milestone-tracker snapshot`.
* **Dates must fall inside the 2025-2027 calendar, and a batch loads atomically.** `milestone_date`, `event_time` and `ingested_at` outside the calendar are rejected when the batch is read, because business-day arithmetic is undefined there. `load` stores a batch and updates the snapshot in one transaction, so a failure leaves neither behind and a rerun retries that batch.
* **`days_in_stage` uses a data clock.** It is measured to the latest ingestion date in the store (or to the as-of date), never to the wall clock, so results are reproducible. When a batch moves that date, untouched open loans get their days refreshed from the stored stage date and the date dimension, without re-folding.
* **Business-day lag counts days in (start, end].** A same-day disclosure has lag 0, and the breach flag is `lag > 3`. This matches "within 3 business days" and keeps the Labor Day case right: an application on Friday 2026-09-04 with disclosure on Wednesday 2026-09-09 has lag 2. The due date is stored for display only.
* **Aging uses completed stages, grouped by the month the stage was entered.** `aging --month` reports one month at a time and shows it in a `month` column. A loan contributes to stage S once the next milestone is set, so open loans (whose time in stage is still growing) do not bias the median down. The cost is that the newest month is always thin.
* **The CLI shows as-known-at as stage counts only.** `snapshot --as-known-at` prints loans per status and stage plus the quarantined ids; the full as-known-at rows come from `milestone_tracker.asof.snapshot_as_known_at` in Python.
* **As-known-at reads the current loan dimension.** Region and loan type are not versioned, so only milestone events are time-travelled. Conflict detection is also limited to what was ingested by the date, so an event quarantined later still counts earlier.

## Testing

```bash
GITHUB_ACTIONS=true CI=true COLUMNS=80 pytest -q
```

87 tests pass. They include: read commands failing on a missing database file without creating it, a command's connection closing when it fails, out-of-calendar milestone, event and ingestion dates rejected before anything is stored, and a failed snapshot update leaving its batch unloaded and loadable on rerun; the 2026 holiday list pinned to a hand-written list and the Labor Day and Thanksgiving business-day cases; 200 seeded random batchings and permutations of a 50-loan event set producing identical snapshots and quarantine lists; incremental maintenance compared with a full rebuild after each of the 20 generated batches; the reversal scenario at as-known-at dates 06-11, 06-13 and after; an independent slow oracle compared with the as-known-at snapshot for 10 sampled dates; and recovery of the planted patterns (exactly the 40 breach loans, the 3 quarantined event_ids, and the Northeast August appraisal backlog at 1.8x or more).

## Project layout

```text
src/milestone_tracker/
  calendar.py   holidays by rule, business-day add and difference, date dimension
  events.py     event schema, Parquet validation, raw store, dedupe and quarantine
  fold.py       fold of events into per-loan state
  snapshot.py   snapshot rows, incremental update, full rebuild
  asof.py       as-known-at reconstruction
  reports.py    stage aging, cycle time, SLA breaches, explain
  generate.py   seeded generator writing Parquet batches
  loader.py     batch-by-batch loading of a data directory
  db.py         DuckDB schema
  model.py      milestones, columns and constants
  cli.py        typer commands
tests/          pytest suite, including an independent oracle
```

## License

MIT. See [LICENSE](LICENSE).

## Maintainer

Maintained by **Aarti Singh**, Financial Analyst with 4+ years of experience across mortgage operations, fintech operations, financial analysis and risk assessment. Her work focuses on data validation, transaction reconciliation and operational insights, with experience using SQL and business intelligence tools.

- Email: [aarti.abli97@gmail.com](mailto:aarti.abli97@gmail.com)
- LinkedIn: [linkedin.com/in/aarti-s-31368321a](https://linkedin.com/in/aarti-s-31368321a)