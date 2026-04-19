"""Fold a loan's events into its current state.

For each milestone the events are applied in (event_time, event_id) order: `set` stores the
event's milestone_date, `reverse` clears it. The last event wins, so the result depends only
on the set of events, never on the order they arrived in.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date

from milestone_tracker.events import Event
from milestone_tracker.model import MILESTONES, TERMINALS


@dataclass
class LoanState:
    loan_id: str
    dates: dict[str, date | None] = field(default_factory=dict)

    @property
    def terminal(self) -> str | None:
        """The terminal state in force: the latest of withdrawn/denied (ties by name)."""
        live = [(self.dates[t], t) for t in TERMINALS if self.dates.get(t) is not None]
        return max(live)[1] if live else None

    @property
    def stage(self) -> str | None:
        """The furthest milestone currently set."""
        for milestone in reversed(MILESTONES):
            if self.dates.get(milestone) is not None:
                return milestone
        return None

    @property
    def stage_date(self) -> date | None:
        stage = self.stage
        return self.dates[stage] if stage else None

    @property
    def status(self) -> str:
        terminal = self.terminal
        if terminal is not None:
            return terminal
        return "funded" if self.dates.get("funding") is not None else "active"


def fold_milestone(events: Iterable[Event]) -> date | None:
    """Resulting date for one milestone, or None when it is unset or reversed."""
    value: date | None = None
    for event in sorted(events, key=lambda e: (e.event_time, e.event_id)):
        value = event.milestone_date if event.action == "set" else None
    return value


def fold_loans(events: Iterable[Event]) -> dict[str, LoanState]:
    """Fold clean events for any number of loans."""
    grouped: dict[tuple[str, str], list[Event]] = defaultdict(list)
    for event in events:
        grouped[(event.loan_id, event.milestone)].append(event)
    states: dict[str, LoanState] = {}
    for (loan_id, milestone), group in grouped.items():
        state = states.setdefault(loan_id, LoanState(loan_id))
        state.dates[milestone] = fold_milestone(group)
    return states
