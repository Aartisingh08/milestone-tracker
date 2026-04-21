"""Vocabulary shared by every module: milestones, actions, regions and snapshot columns."""

from __future__ import annotations

MILESTONES: tuple[str, ...] = (
    "application",
    "disclosure",
    "appraisal_ordered",
    "appraisal_received",
    "underwriting",
    "approval",
    "clear_to_close",
    "closing",
    "funding",
)
TERMINALS: tuple[str, ...] = ("denied", "withdrawn")
EVENT_MILESTONES: frozenset[str] = frozenset(MILESTONES) | frozenset(TERMINALS)
ACTIONS: frozenset[str] = frozenset({"set", "reverse"})

REGIONS: tuple[str, ...] = ("Northeast", "Southeast", "Midwest", "West")
LOAN_TYPES: tuple[str, ...] = ("conventional", "FHA", "VA", "jumbo")

# Disclosure must go out within this many business days of the application.
SLA_DISCLOSURE_DAYS = 3

LAG_PAIRS: tuple[tuple[str, str], ...] = tuple(zip(MILESTONES, MILESTONES[1:], strict=False))


def lag_column(start: str, end: str) -> str:
    return f"lag_{start}_to_{end}"


LAG_COLUMNS: tuple[str, ...] = tuple(lag_column(a, b) for a, b in LAG_PAIRS)

SNAPSHOT_COLUMNS: tuple[str, ...] = (
    "loan_id",
    "region",
    "loan_type",
    "status",
    "stage",
    "stage_date",
    "days_in_stage",
    *(f"{m}_date" for m in (*MILESTONES, *TERMINALS)),
    *LAG_COLUMNS,
    "application_to_funding_days",
    "disclosure_due_date",
    "disclosure_sla_breach",
)
