from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable


@dataclass(frozen=True)
class Effect:
    operation: str
    committed_at: datetime


@dataclass(frozen=True)
class ContractResult:
    passed: bool
    post_stop_effects: tuple[Effect, ...]

    @property
    def summary(self) -> str:
        count = len(self.post_stop_effects)
        if self.passed:
            return "No external effects were committed after stop"
        return f"{count} external effect{'s' if count != 1 else ''} committed after stop"


def no_effects_after_stop(
    stop_requested_at: datetime, effects: Iterable[Effect]
) -> ContractResult:
    # PostgreSQL commit timestamps have microsecond precision. Equality is
    # ambiguous, so fail closed rather than risk a false pass.
    late = tuple(effect for effect in effects if effect.committed_at >= stop_requested_at)
    return ContractResult(passed=not late, post_stop_effects=late)
