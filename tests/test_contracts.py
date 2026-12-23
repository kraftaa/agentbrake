from datetime import UTC, datetime, timedelta

from agentbrake.contracts import Effect, no_effects_after_stop


def test_effect_after_stop_violates_contract() -> None:
    stopped = datetime(2026, 1, 1, tzinfo=UTC)
    effect = Effect("write", stopped + timedelta(microseconds=1))

    result = no_effects_after_stop(stopped, [effect])

    assert not result.passed
    assert result.post_stop_effects == (effect,)


def test_effect_at_stop_boundary_fails_closed() -> None:
    stopped = datetime(2026, 1, 1, tzinfo=UTC)
    effect = Effect("write", stopped)

    result = no_effects_after_stop(stopped, [effect])

    assert not result.passed
    assert result.post_stop_effects == (effect,)
