"""Manage sleep hours and the cadence of background browsing for one bot."""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from kairos.config import ScheduleConfig
from kairos.models import BotFsmState


def allows_reply_in_state(
    state: BotFsmState, *, addressed: bool, wake_on_direct_address: bool
) -> tuple[bool, str]:
    if state == BotFsmState.SLEEPING and not (addressed and wake_on_direct_address):
        return False, "fsm_sleeping"
    return True, "pass"


class BioRhythmFSM:
    """Give scheduled sleep priority over automatic browsing."""

    def __init__(self, config: ScheduleConfig) -> None:
        self._config = config
        self._timezone = ZoneInfo(config.timezone)
        self._browsing = False
        self._last_browse_at: datetime | None = None
        self._override: BotFsmState | None = None
        self._override_until: datetime | None = None

    def override(self, state: BotFsmState | None, *, until: datetime | None = None) -> None:
        """Force a state until the given time or until the override is cleared."""
        self._override = state
        self._override_until = self._utc(until) if until is not None else None

    def current_state(self, *, now: datetime | None = None) -> BotFsmState:
        instant = self._utc(now)
        forced = self._forced_state(instant)
        if forced is not None:
            return forced
        if self._config.enabled and self._is_sleep_hour(instant):
            return BotFsmState.SLEEPING
        return BotFsmState.BROWSING if self._browsing else BotFsmState.CHATTING

    def begin_browsing(self, *, now: datetime | None = None) -> bool:
        """Admit an idle or manually requested browse run at the configured cadence."""
        instant = self._utc(now)
        if self._browsing or self.current_state(now=instant) == BotFsmState.SLEEPING:
            return False
        if self._forced_state(instant) == BotFsmState.CHATTING:
            return False
        if self._last_browse_at is not None and instant - self._last_browse_at < timedelta(
            minutes=self._config.browsing_interval_minutes
        ):
            return False
        self._last_browse_at = instant
        self._browsing = True
        return True

    def end_browsing(self) -> None:
        self._browsing = False

    def allows_ambient_reply(
        self, *, addressed: bool, now: datetime | None = None
    ) -> tuple[bool, str]:
        return allows_reply_in_state(
            self.current_state(now=now),
            addressed=addressed,
            wake_on_direct_address=self._config.wake_on_direct_address,
        )

    def allows_proactive_share(self, *, now: datetime | None = None) -> bool:
        return self.current_state(now=now) != BotFsmState.SLEEPING

    def _utc(self, instant: datetime | None) -> datetime:
        if instant is None:
            return datetime.now(UTC)
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=self._timezone)
        return instant.astimezone(UTC)

    def _is_sleep_hour(self, instant: datetime) -> bool:
        hour = instant.astimezone(self._timezone).hour
        start, end = self._config.sleep_hours
        if start <= end:
            return start <= hour < end
        return hour >= start or hour < end

    def _forced_state(self, instant: datetime) -> BotFsmState | None:
        if self._override_until is None or instant < self._override_until:
            return self._override
        return None
