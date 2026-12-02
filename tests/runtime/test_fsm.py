from datetime import UTC, datetime, timedelta

from runtime_config_fixture import runtime_config

from kairos.config import ScheduleConfig
from kairos.models import BotFsmState
from kairos.runtime.fsm import BioRhythmFSM


def test_sleep_hours_follow_the_configured_timezone_and_allow_direct_wake() -> None:
    fsm = BioRhythmFSM(runtime_config(ScheduleConfig, enabled=True))
    sleep_start = datetime(2026, 11, 30, 17, tzinfo=UTC)  # 01:00 in Shanghai
    sleep_end = datetime(2026, 12, 1, 0, tzinfo=UTC)

    assert fsm.current_state(now=sleep_start - timedelta(seconds=1)) == BotFsmState.CHATTING
    assert fsm.current_state(now=sleep_start) == BotFsmState.SLEEPING
    assert fsm.allows_ambient_reply(addressed=False, now=sleep_start) == (False, "fsm_sleeping")
    assert fsm.allows_ambient_reply(addressed=True, now=sleep_start) == (True, "pass")
    assert not fsm.allows_proactive_share(now=sleep_start)
    assert not fsm.begin_browsing(now=sleep_start)
    assert fsm.current_state(now=sleep_end) == BotFsmState.CHATTING
    assert fsm.allows_proactive_share(now=sleep_end)


def test_browsing_has_a_cadence_and_sleep_can_start_during_a_run() -> None:
    fsm = BioRhythmFSM(
        runtime_config(
            ScheduleConfig,
            enabled=True,
            timezone="UTC",
            sleep_hours=(23, 7),
            browsing_interval_minutes=45,
        )
    )
    awake = datetime(2026, 12, 1, 22, 54, tzinfo=UTC)
    assert fsm.begin_browsing(now=awake)
    assert fsm.current_state(now=awake) == BotFsmState.BROWSING
    assert not fsm.begin_browsing(now=awake)
    assert fsm.current_state(now=awake + timedelta(minutes=6)) == BotFsmState.SLEEPING
    fsm.end_browsing()
    assert fsm.current_state(now=awake + timedelta(hours=3)) == BotFsmState.SLEEPING

    wake = datetime(2026, 12, 2, 7, tzinfo=UTC)
    assert fsm.begin_browsing(now=wake)
    fsm.end_browsing()
    assert fsm.current_state(now=wake) == BotFsmState.CHATTING
    assert not fsm.begin_browsing(now=wake + timedelta(minutes=44))
    assert fsm.begin_browsing(now=wake + timedelta(minutes=45))


def test_temporary_override_and_disabled_direct_wake() -> None:
    now = datetime(2026, 12, 1, tzinfo=UTC)
    fsm = BioRhythmFSM(runtime_config(ScheduleConfig, wake_on_direct_address=False))
    assert fsm.current_state(now=now) == BotFsmState.CHATTING

    fsm.override(BotFsmState.SLEEPING, until=now + timedelta(minutes=1))
    assert fsm.allows_ambient_reply(addressed=True, now=now) == (False, "fsm_sleeping")
    assert not fsm.allows_proactive_share(now=now)
    assert fsm.current_state(now=now + timedelta(minutes=1)) == BotFsmState.CHATTING

    fsm.override(BotFsmState.CHATTING)
    assert not fsm.begin_browsing(now=now)
    fsm.override(BotFsmState.BROWSING)
    assert fsm.current_state(now=now) == BotFsmState.BROWSING
    assert fsm.begin_browsing(now=now)
    fsm.end_browsing()
    fsm.override(None)
    assert fsm.current_state(now=now) == BotFsmState.CHATTING
