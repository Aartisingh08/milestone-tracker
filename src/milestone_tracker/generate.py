"""Seeded generator for loan applications and their milestone events.

Properties of the default data set (3,000 applications, 20 batches):

* applications on business days between 2026-05-01 and 2026-10-31; loan types and regions
  drawn at random; exactly 8% withdrawn and 5% denied;
* stage durations in business days are lognormal, scaled per loan type;
* 20% of the later milestones are first entered with an estimated date and corrected by a
  later event;
* 3% of events are ingested 1-10 days late, 1% are redelivered with the same event_id, and
  2% of approvals are reversed and set again later;
* planted patterns: Northeast appraisals ordered in August 2026 take twice as long; exactly 40
  loans have disclosure after the 3rd business day (some span Labor Day); exactly 3 event_ids
  are redelivered with a conflicting payload.

Events are sorted by ingestion time and cut into equally sized batches, so a late event lands
in a later batch than the events that came after it in event time.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from milestone_tracker.calendar import get_calendar
from milestone_tracker.events import Event, events_to_frame
from milestone_tracker.model import LOAN_TYPES, MILESTONES, REGIONS

TYPE_WEIGHTS = (0.55, 0.20, 0.12, 0.13)
TYPE_MULTIPLIER = {"conventional": 1.0, "FHA": 1.2, "VA": 1.1, "jumbo": 1.3}

# (median business days, sigma of the log) for the transition into each milestone after
# disclosure; application -> disclosure is drawn separately.
STAGE_DURATIONS = {
    "appraisal_ordered": (1.5, 0.5),
    "appraisal_received": (4.0, 0.45),
    "underwriting": (3.0, 0.5),
    "approval": (5.0, 0.5),
    "clear_to_close": (4.0, 0.5),
    "closing": (4.0, 0.4),
    "funding": (2.0, 0.4),
}
# Milestones whose date is sometimes first entered as an estimate and corrected by a later event.
PROVISIONAL_MILESTONES = frozenset(
    {
        "appraisal_ordered",
        "appraisal_received",
        "underwriting",
        "clear_to_close",
        "closing",
        "funding",
    }
)
DISCLOSURE_LAGS = (0, 1, 2, 3)
DISCLOSURE_WEIGHTS = (0.30, 0.35, 0.25, 0.10)


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int = 20260
    n_loans: int = 3000
    n_batches: int = 20
    start: date = date(2026, 5, 1)
    end: date = date(2026, 10, 31)
    withdrawn_share: float = 0.08
    denied_share: float = 0.05
    late_share: float = 0.03
    redelivery_share: float = 0.01
    reversal_share: float = 0.02
    provisional_share: float = 0.20
    n_breaches: int = 40
    n_spanning: int = 8
    n_conflicts: int = 3

    @classmethod
    def scaled(cls, n_loans: int, **overrides) -> GeneratorConfig:
        """A config for a smaller data set, with the planted counts scaled down."""
        ratio = n_loans / 3000
        base = cls(
            n_loans=n_loans,
            n_breaches=max(1, round(40 * ratio)),
            n_spanning=max(1, round(8 * ratio)),
            n_conflicts=max(1, round(3 * ratio)),
        )
        return replace(base, **overrides)


@dataclass
class Planted:
    breach_loan_ids: list[str] = field(default_factory=list)
    conflict_event_ids: list[str] = field(default_factory=list)
    reversed_loan_ids: list[str] = field(default_factory=list)


@dataclass
class GeneratedData:
    config: GeneratorConfig
    loans: list[tuple[str, str, str]]
    batches: list[list[Event]]
    planted: Planted

    @property
    def events(self) -> list[Event]:
        return [e for batch in self.batches for e in batch]


def _at(rng: random.Random, day: date) -> datetime:
    return datetime.combine(day, datetime.min.time()) + timedelta(
        seconds=rng.randint(8 * 3600, 18 * 3600)
    )


def generate(config: GeneratorConfig | None = None) -> GeneratedData:
    config = config or GeneratorConfig()
    rng = random.Random(config.seed)
    cal = get_calendar()
    business_days = [
        d
        for d in (
            config.start + timedelta(days=i) for i in range((config.end - config.start).days + 1)
        )
        if cal.is_business_day(d)
    ]
    n = config.n_loans
    outcomes = ["withdrawn"] * round(n * config.withdrawn_share) + ["denied"] * round(
        n * config.denied_share
    )
    outcomes += ["funded"] * (n - len(outcomes))
    rng.shuffle(outcomes)

    funded = [i for i, o in enumerate(outcomes) if o == "funded"]
    breach_idx = rng.sample(funded, config.n_breaches)
    spanning = set(breach_idx[: config.n_spanning])
    breach_set = set(breach_idx)
    labor_week = [date(2026, 9, 2), date(2026, 9, 3), date(2026, 9, 4)]

    loans: list[tuple[str, str, str]] = []
    provisional: set[str] = set()
    events: list[Event] = []
    planted = Planted()
    counter = 0

    def emit(loan_id: str, milestone: str, action: str, day: date, event_time: datetime) -> Event:
        nonlocal counter
        counter += 1
        late = rng.random() < config.late_share
        delay = timedelta(seconds=rng.randint(60, 4 * 3600))
        if late:
            delay += timedelta(days=rng.randint(1, 10))
        event = Event(
            f"E{counter:07d}", loan_id, milestone, action, day, event_time, event_time + delay
        )
        events.append(event)
        return event

    for i in range(n):
        loan_id = f"L{i + 1:06d}"
        region = rng.choice(REGIONS)
        loan_type = rng.choices(LOAN_TYPES, TYPE_WEIGHTS)[0]
        loans.append((loan_id, region, loan_type))
        outcome = outcomes[i]
        applied = rng.choice(labor_week) if i in spanning else rng.choice(business_days)
        mult = TYPE_MULTIPLIER[loan_type]

        if i in breach_set:
            disclosure_lag = rng.randint(4, 6) if i in spanning else rng.randint(4, 8)
            planted.breach_loan_ids.append(loan_id)
        else:
            disclosure_lag = rng.choices(DISCLOSURE_LAGS, DISCLOSURE_WEIGHTS)[0]

        # Milestone dates in order; the loan may stop early.
        stop = len(MILESTONES)
        if outcome == "withdrawn":
            stop = rng.randint(1, len(MILESTONES) - 2)
        elif outcome == "denied":
            stop = MILESTONES.index("underwriting") + 1

        dates: dict[str, date] = {"application": applied}
        events_for_loan: list[tuple[str, str, date, datetime]] = [
            ("application", "set", applied, _at(rng, applied))
        ]
        current = applied
        for index in range(1, stop):
            milestone = MILESTONES[index]
            if milestone == "disclosure":
                lag = disclosure_lag
            else:
                median, sigma = STAGE_DURATIONS[milestone]
                lag = max(1, round(rng.lognormvariate(0, sigma) * median * mult))
                if (
                    milestone == "appraisal_received"
                    and region == "Northeast"
                    and (current.year, current.month) == (2026, 8)
                ):
                    lag *= 2
            current = cal.add_business_days(current, lag)
            dates[milestone] = current
            events_for_loan.append((milestone, "set", current, _at(rng, current)))
            if milestone == "approval" and rng.random() < config.reversal_share:
                undone = cal.add_business_days(current, 1)
                again = cal.add_business_days(current, rng.randint(2, 4))
                events_for_loan.append((milestone, "reverse", undone, _at(rng, undone)))
                events_for_loan.append((milestone, "set", again, _at(rng, again)))
                current = again
                planted.reversed_loan_ids.append(loan_id)

        last = current
        if outcome == "denied":
            events_for_loan.append(("denied", "set", last, _at(rng, last)))
        elif outcome == "withdrawn":
            day = cal.add_business_days(last, rng.randint(1, 5))
            events_for_loan.append(("withdrawn", "set", day, _at(rng, day)))
        for milestone, action, day, when in events_for_loan:
            if (
                action == "set"
                and milestone in PROVISIONAL_MILESTONES
                and rng.random() < config.provisional_share
            ):
                early = cal.add_business_days(day, -rng.randint(1, 2))
                provisional.add(
                    emit(
                        loan_id,
                        milestone,
                        "set",
                        early,
                        when - timedelta(seconds=rng.randint(600, 7200)),
                    ).event_id
                )
            emit(loan_id, milestone, action, day, when)

    originals = list(events)

    # Exact redeliveries: the same event again, ingested a little later.
    for event in rng.sample(originals, round(len(originals) * config.redelivery_share)):
        again = replace(
            event, ingested_at=event.ingested_at + timedelta(seconds=rng.randint(3600, 3 * 86400))
        )
        events.append(again)

    # Conflicting redeliveries: same event_id, different milestone_date.
    breach_ids = set(planted.breach_loan_ids)
    candidates = [
        e
        for e in originals
        if e.milestone == "clear_to_close"
        and e.loan_id not in breach_ids
        and e.loan_id not in planted.reversed_loan_ids
        and e.event_id not in provisional
    ]
    for event in rng.sample(candidates, config.n_conflicts):
        moved = cal.add_business_days(event.milestone_date, 1)
        events.append(
            replace(
                event,
                milestone_date=moved,
                ingested_at=event.ingested_at + timedelta(seconds=rng.randint(3600, 3 * 86400)),
            )
        )
        planted.conflict_event_ids.append(event.event_id)
    planted.conflict_event_ids.sort()

    events.sort(key=lambda e: (e.ingested_at, e.event_id, e.milestone_date))
    size, extra = divmod(len(events), config.n_batches)
    batches, cursor = [], 0
    for b in range(config.n_batches):
        take = size + (1 if b < extra else 0)
        batches.append(events[cursor : cursor + take])
        cursor += take
    return GeneratedData(config, loans, batches, planted)


def write_dataset(data: GeneratedData, out_dir: Path | str) -> list[Path]:
    """Write loans.parquet and batch_NN.parquet files; returns the batch paths."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        data.loans,
        schema={"loan_id": pl.String, "region": pl.String, "loan_type": pl.String},
        orient="row",
    ).write_parquet(out / "loans.parquet")
    paths = []
    for number, batch in enumerate(data.batches, start=1):
        path = out / f"batch_{number:02d}.parquet"
        events_to_frame(batch).write_parquet(path)
        paths.append(path)
    return paths
