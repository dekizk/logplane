"""Shared immutable scheduling policy for task publishers and projections."""

from __future__ import annotations

from fractions import Fraction
from math import isinf
from sys import float_info
from typing import Iterable, Optional


COST_ARITHMETIC = "decimal_v1"
TASK_PRIORITY_CLASSES = ("low", "normal", "high", "urgent")
DEFAULT_TASK_PRIORITY = "normal"
_PRIORITY_RANK = {
    priority: rank for rank, priority in enumerate(TASK_PRIORITY_CLASSES)
}


def exact_usd(value: float) -> Fraction:
    """Treat the round-trippable decimal spelling of a JSON number as exact.

    Keep sub-cent charges without a fixed scale or a process-wide decimal
    precision setting. Convert to a JSON number only for display, not admission.
    """
    return Fraction(str(value)) if value else Fraction()


def usd_display_fields(
    amount: Fraction | float, *, field: str = "cost_usd", compact: bool = False,
) -> dict[str, int | float]:
    """Bound only the reported number, never the amount used for admission."""
    if amount > float_info.max:
        return {field: float_info.max, f"{field}_overflow": True}
    if isinstance(amount, Fraction):
        # Telemetry has historically rendered whole-dollar totals as integers.
        if compact and amount.denominator == 1:
            return {field: amount.numerator}
        return {field: float(amount)}
    return {field: amount}


def legacy_cost_sum(values: Iterable[float], *, compensated: bool) -> float:
    """Reproduce both historical float sums, independent of the replay host.

    All inputs are non-negative floats. Older CPython added left to right;
    newer versions accumulate the rounding residual (Neumaier summation).
    Neither decimal sums nor a tolerance reproduce those admission boundaries.
    """
    total = correction = 0.0
    for value in values:
        updated = total + value
        if compensated:
            if isinf(updated):
                return updated
            if total >= value:
                correction += (total - updated) + value
            else:
                correction += (value - updated) + total
        total = updated
    return total + correction


def validate_task_priority(value: object) -> str:
    """Return a supported priority string or raise a stable public error."""
    if not isinstance(value, str) or value not in _PRIORITY_RANK:
        labels = ", ".join(TASK_PRIORITY_CLASSES)
        raise ValueError(f"priority must be one of: {labels}")
    return value


def task_schedule_key(
    priority: str,
    created_event_id: Optional[int],
    task_id: int,
) -> tuple[int, int, int]:
    """Sort urgent work first, then preserve immutable creation order."""
    validated = validate_task_priority(priority)
    creation_order = created_event_id if created_event_id is not None else task_id
    return (-_PRIORITY_RANK[validated], creation_order, task_id)
