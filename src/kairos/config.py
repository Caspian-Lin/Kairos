"""Typed runtime settings loaded from YAML."""

import os
import re
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

_ENV_PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_NUMERIC_BOT_ID = re.compile(r"[0-9]+")

type LLMProvider = Literal[
    "openai", "openai_compatible", "anthropic", "opencode_go", "google_ai_studio"
]
type LLMAPIFormat = Literal[
    "openai_chat_completions", "openai_responses", "anthropic_messages", "gemini_generate_content"
]
type LLMThinkingLevel = Literal["minimal", "low", "medium", "high"]

_LLM_PRESETS: dict[LLMProvider, dict[LLMAPIFormat, str]] = {
    "openai": {
        "openai_chat_completions": "https://api.openai.com/v1",
        "openai_responses": "https://api.openai.com/v1",
    },
    "openai_compatible": {"openai_chat_completions": "", "openai_responses": ""},
    "anthropic": {"anthropic_messages": "https://api.anthropic.com/v1"},
    "opencode_go": {
        "openai_chat_completions": "https://opencode.ai/inference/go/openai/v1",
        "openai_responses": "https://opencode.ai/inference/go/openai/v1",
        "anthropic_messages": "https://opencode.ai/inference/go/anthropic/v1",
        "gemini_generate_content": "https://opencode.ai/inference/go/google/v1beta",
    },
    "google_ai_studio": {
        "gemini_generate_content": "https://generativelanguage.googleapis.com/v1beta",
    },
}


class _ConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, allow_inf_nan=False)


class PostgresConfig(_ConfigModel):
    dsn: str = Field(min_length=1, repr=False)
    pool_min_size: int = Field(default=2, ge=0)
    pool_max_size: int = Field(default=10, gt=0)

    @model_validator(mode="after")
    def validate_pool_sizes(self) -> Self:
        if self.pool_min_size > self.pool_max_size:
            raise ValueError("pool_min_size must be less than or equal to pool_max_size")
        return self


class OneBotWSConfig(_ConfigModel):
    host: str = "127.0.0.1"
    port: int = Field(default=8080, ge=0, le=65535)
    path: str = Field(default="/onebot/v11/ws", pattern=r"^/")
    access_token: str | None = Field(default=None, repr=False)
    send_timeout_seconds: float = Field(default=10.0, gt=0)


class LLMModelConfig(_ConfigModel):
    provider: LLMProvider = "openai_compatible"
    api_format: LLMAPIFormat | None = None
    base_url: str | None = Field(default=None, min_length=1, repr=False)
    api_key: str = Field(min_length=1, repr=False)
    model: str = Field(min_length=1)
    timeout_connect: float = Field(default=5.0, gt=0)
    timeout_read: float = Field(default=20.0, gt=0)
    max_retries: int = Field(default=2, ge=0)
    max_concurrency: int = Field(default=5, gt=0)
    temperature: float | None = None
    max_tokens: int | None = Field(default=None, gt=0)
    thinking_level: LLMThinkingLevel | None = None

    @property
    def request_format(self) -> LLMAPIFormat:
        if self.api_format is not None:
            return self.api_format
        return next(iter(_LLM_PRESETS[self.provider]))

    @property
    def endpoint_base_url(self) -> str:
        return self.base_url or _LLM_PRESETS[self.provider][self.request_format]

    @property
    def request_temperature(self) -> float | None:
        if (
            self.provider == "openai_compatible"
            and self.request_format == "openai_chat_completions"
            and not self.model_fields_set.intersection({"provider", "temperature"})
        ):
            return 0.8
        return self.temperature

    @model_validator(mode="after")
    def validate_provider(self) -> Self:
        if self.request_format not in _LLM_PRESETS[self.provider]:
            raise ValueError(
                f"api_format {self.request_format!r} is unsupported by {self.provider!r}"
            )
        if not self.endpoint_base_url:
            raise ValueError("openai_compatible requires base_url")
        try:
            url = urlsplit(self.endpoint_base_url)
        except ValueError:
            raise ValueError("base_url must be an absolute HTTP(S) URL") from None
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "base_url must be an absolute HTTP(S) URL without credentials, query or fragment"
            )
        if not self.api_key.strip():
            raise ValueError("api_key must contain a credential")
        if self.thinking_level is not None and self.request_format != "gemini_generate_content":
            raise ValueError("thinking_level requires gemini_generate_content")
        return self


class LoggingConfig(_ConfigModel):
    level: str = "INFO"
    json_format: bool = False


class AdminUIConfig(_ConfigModel):
    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = Field(default=8081, ge=0, le=65535)
    access_token: str | None = Field(default=None, min_length=1, repr=False)
    log_buffer_size: int = Field(default=500, ge=50, le=5000)
    trace_buffer_size: int = Field(default=100, ge=20, le=1000)


class GlobalConfig(_ConfigModel):
    postgres: PostgresConfig
    onebot_ws: OneBotWSConfig = Field(default_factory=OneBotWSConfig)
    llm_models: dict[str, LLMModelConfig] = Field(default_factory=dict)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    admin_ui: AdminUIConfig = Field(default_factory=AdminUIConfig)


class DebounceConfig(_ConfigModel):
    normal_seconds: float = Field(default=1.8, ge=0)
    max_wait_seconds: float = Field(default=4.5, ge=0)
    mention_seconds: float = Field(default=0.5, ge=0)


class RateLimitConfig(_ConfigModel):
    cooldown_seconds: float = Field(default=3.0, ge=0)
    peer_bot_max_turns: int = Field(default=2, ge=0)


class StaleCheckConfig(_ConfigModel):
    direct_max_delta: int = Field(default=1, ge=0)
    reply_max_delta: int = Field(default=5, ge=0)

    @model_validator(mode="after")
    def validate_delta_limits(self) -> Self:
        if self.direct_max_delta > self.reply_max_delta:
            raise ValueError("direct_max_delta must be less than or equal to reply_max_delta")
        return self


class ReplySplitConfig(_ConfigModel):
    enabled: bool = False
    split_paragraphs: bool = True
    max_bubbles: int = Field(default=3, ge=1, le=5)
    min_delay_seconds: float = Field(default=0.5, ge=0)
    max_delay_seconds: float = Field(default=1.2, ge=0)

    @model_validator(mode="after")
    def validate_delays(self) -> Self:
        if self.min_delay_seconds > self.max_delay_seconds:
            raise ValueError("min_delay_seconds must be less than or equal to max_delay_seconds")
        return self


class GateConfig(_ConfigModel):
    enabled: bool = False
    persona_card: str = Field(default="", max_length=200)
    recent_messages_limit: int = Field(default=12, gt=0)
    timeout_seconds: float = Field(default=1.5, gt=0)
    fail_open: bool = False
    energy_max: float = Field(default=100.0, gt=0)
    energy_recover_per_min: float = Field(default=5.0, ge=0)
    energy_cost_reply: float = Field(default=25.0, ge=0)
    energy_cost_react: float = Field(default=5.0, ge=0)


class CompactionConfig(_ConfigModel):
    enabled: bool = False
    input_token_budget: int = Field(default=65536, ge=512)
    trigger_tokens: int = Field(default=65536, ge=512)
    target_summary_tokens: int = Field(default=16384, ge=128)
    max_retries: int = Field(default=3, ge=1, le=5)
    trigger_ratio: float = Field(default=0.75, gt=0, le=1.0)
    keep_recent_messages: int = Field(default=16, gt=0)
    summary_max_tokens: int = Field(default=300, gt=0)
    max_persisted_summaries: int = Field(default=3, gt=0)

    @model_validator(mode="after")
    def validate_compaction_target(self) -> Self:
        if {
            "target_summary_tokens",
            "trigger_tokens",
        } <= self.model_fields_set and self.target_summary_tokens >= self.trigger_tokens:
            raise ValueError("target_summary_tokens must be less than trigger_tokens")
        return self


class MemoryConfig(_ConfigModel):
    enabled: bool = False
    warm_trigger_messages: int = Field(default=6, gt=0)
    max_notes_recalled: int = Field(default=5, ge=0)
    max_impressions_recalled: int = Field(default=10, ge=0)
    note_extract_interval_messages: int = Field(default=12, gt=0)


type ClockHour = Annotated[int, Field(ge=0, le=23)]
type NonNegativeMinutes = Annotated[int, Field(ge=0)]


class ScheduleConfig(_ConfigModel):
    enabled: bool = False
    timezone: str = "Asia/Shanghai"
    sleep_hours: tuple[ClockHour, ClockHour] = (1, 8)
    browsing_interval_minutes: int = Field(default=45, gt=0)
    wake_on_direct_address: bool = True

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("timezone must name an installed IANA time zone") from exc
        return value


class WorkspaceConfig(_ConfigModel):
    enabled: bool = False
    root_dir: str = Field(default="data/bots", min_length=1)
    max_file_bytes: int = Field(default=5 * 1024 * 1024, gt=0)
    max_total_bytes: int = Field(default=128 * 1024 * 1024, gt=0)
    max_files: int = Field(default=500, gt=0)


def _validate_activity_url(value: str) -> str:
    try:
        url = urlsplit(value)
        if url.scheme in {"http", "https"} and url.hostname and url.username is None:
            return value
    except ValueError:
        pass
    raise ValueError("URL must be an absolute HTTP(S) URL without embedded credentials")


class ActivityConfig(_ConfigModel):
    enabled: bool = False
    rss_feeds: list[str] = Field(default_factory=list, repr=False)
    max_daily_shares_per_group: int = Field(default=2, ge=0)
    min_share_gap_hours: float = Field(default=4.0, ge=0)
    quiet_window_minutes: tuple[NonNegativeMinutes, NonNegativeMinutes] = (15, 45)
    min_interest_score: float = Field(default=8.5, ge=0, le=10)
    default_ttl_hours: int = Field(default=8, gt=0)

    @field_validator("rss_feeds")
    @classmethod
    def validate_feeds(cls, values: list[str]) -> list[str]:
        return [_validate_activity_url(value) for value in values]

    @model_validator(mode="after")
    def validate_quiet_window(self) -> Self:
        if self.quiet_window_minutes[0] > self.quiet_window_minutes[1]:
            raise ValueError("quiet_window_minutes must be in ascending order")
        return self


class ImageGenConfig(_ConfigModel):
    enabled: bool = False
    provider: str = Field(default="openai_compatible", min_length=1)
    base_url: str | None = Field(default=None, repr=False)
    api_key: str = Field(default="", repr=False, exclude=True)
    model: str = ""
    cooldown_minutes: int = Field(default=60, ge=0)
    timeout_seconds: float = Field(default=30.0, gt=0)

    @field_validator("base_url")
    @classmethod
    def validate_base_url(cls, value: str | None) -> str | None:
        if value is not None:
            _validate_activity_url(value)
            if urlsplit(value).query or urlsplit(value).fragment:
                raise ValueError("base_url must omit query and fragment")
        return value


class BotProfile(_ConfigModel):
    bot_id: str = Field(min_length=1)
    self_id: int
    nickname: str
    trigger_names: list[str] = Field(default_factory=list)
    profile_type: Literal["social_companion", "utility_assistant"] = "social_companion"
    persona_prompt: str
    prompt_style: Literal["companion", "strict"] = "companion"
    instruction_reminder: str = Field(default="", max_length=500)
    enabled_tools: list[str] = Field(default_factory=list)
    llm: dict[str, LLMModelConfig] = Field(default_factory=dict)
    chat_model_key: str = "chat"
    gate_model_key: str | None = None
    worker_model_key: str | None = None
    # Legacy YAMLs can still opt into the original ambient-chat behavior.
    trigger_mode: Literal["mention_only", "all_with_veto"] | None = Field(default=None, repr=False)
    allowed_groups: list[int] = Field(default_factory=list)
    debug_groups: list[int] = Field(default_factory=list)
    debounce: DebounceConfig = Field(default_factory=DebounceConfig)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    stale_check: StaleCheckConfig = Field(default_factory=StaleCheckConfig)
    reply_split: ReplySplitConfig = Field(default_factory=ReplySplitConfig)
    poke_reply: str = Field(default="QAQ", max_length=80)
    ring_buffer_size: int = Field(default=40, gt=0)
    gate: GateConfig = Field(default_factory=GateConfig)
    compaction: CompactionConfig = Field(default_factory=CompactionConfig)
    memory: MemoryConfig = Field(default_factory=MemoryConfig)
    schedule: ScheduleConfig = Field(default_factory=ScheduleConfig)
    workspace: WorkspaceConfig = Field(default_factory=WorkspaceConfig)
    activity: ActivityConfig = Field(default_factory=ActivityConfig)
    image_gen: ImageGenConfig = Field(default_factory=ImageGenConfig)

    @field_validator("trigger_names", mode="after")
    @classmethod
    def clean_trigger_names(cls, values: list[str]) -> list[str]:
        seen: set[str] = set()
        cleaned: list[str] = []
        for raw in values:
            item = raw.strip()
            folded = item.casefold()
            if item and folded not in seen:
                seen.add(folded)
                cleaned.append(item)
        return cleaned

    @field_validator(
        "debounce",
        "rate_limit",
        "stale_check",
        "reply_split",
        "gate",
        "compaction",
        "memory",
        "schedule",
        "workspace",
        "activity",
        "image_gen",
        mode="before",
    )
    @classmethod
    def default_empty_block(cls, value: Any) -> Any:
        return {} if value is None else value


def _expand_env(value: Any, path: Path) -> Any:
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            name = match[1]
            try:
                return os.environ[name]
            except KeyError:
                raise ValueError(f"{path}: missing environment variable {name}") from None

        return _ENV_PLACEHOLDER.sub(replace, value)
    if isinstance(value, dict):
        return {key: _expand_env(item, path) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item, path) for item in value]
    return value


def _load_config_file[Config: _ConfigModel](
    path: Path, config_type: type[Config], *, bot_id: str | None = None
) -> Config:
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.MarkedYAMLError as exc:
        mark = exc.problem_mark
        location = f":{mark.line + 1}:{mark.column + 1}" if mark else ""
        raise ValueError(f"{path}{location}: invalid YAML") from None
    except yaml.YAMLError:
        raise ValueError(f"{path}: invalid YAML") from None

    # Expand after YAML parsing so environment values remain literal scalars.
    expanded = _expand_env(data, path)
    if bot_id is not None and isinstance(expanded, dict):
        if str(expanded.get("bot_id", bot_id)) != bot_id:
            raise ValueError(f"{path}: bot_id must match the numeric filename ({bot_id})")
        expanded["bot_id"] = bot_id
    try:
        return config_type.model_validate(expanded)
    except ValidationError as exc:
        variables: set[str] = set()
        for error in exc.errors(include_context=False, include_input=False, include_url=False):
            value = data
            for part in error["loc"]:
                if isinstance(value, dict):
                    value = value.get(part)
                elif isinstance(value, list) and isinstance(part, int) and 0 <= part < len(value):
                    value = value[part]
                else:
                    value = None
                    break
            if isinstance(value, str):
                variables.update(_ENV_PLACEHOLDER.findall(value))
        hint = f"\nCheck {', '.join(sorted(variables))} in .env." if variables else ""
        raise ValueError(f"{path}: {exc}{hint}") from None


def load_global_config(path: str | Path) -> GlobalConfig:
    """Load the shared PostgreSQL, gateway, LLM and logging settings."""
    return _load_config_file(Path(path), GlobalConfig)


def load_bot_profiles(
    bots_dir: str | Path, global_config: GlobalConfig | None = None
) -> list[BotProfile]:
    """Load numeric Bot YAML files in KAIROS_ENABLED_BOTS order."""
    selection = os.environ.get("KAIROS_ENABLED_BOTS", "").strip()
    if not selection:
        raise ValueError("Set KAIROS_ENABLED_BOTS in .env to the numeric Bot IDs to start")
    bot_ids = [bot_id.strip() for bot_id in selection.split(",")]
    if any(_NUMERIC_BOT_ID.fullmatch(bot_id) is None for bot_id in bot_ids):
        raise ValueError("KAIROS_ENABLED_BOTS must be a comma-separated list of numeric Bot IDs")
    if len(set(bot_ids)) != len(bot_ids):
        raise ValueError("KAIROS_ENABLED_BOTS contains a duplicate Bot ID")

    directory = Path(bots_dir)
    if global_config is None:
        global_config = load_global_config(directory.parent / "global.yaml")
    profiles: list[BotProfile] = []
    self_ids: set[int] = set()
    for bot_id in bot_ids:
        path = directory / f"{bot_id}.yaml"
        if not path.is_file():
            raise ValueError(f"{path}: missing profile selected by KAIROS_ENABLED_BOTS")
        profile = _load_config_file(path, BotProfile, bot_id=bot_id)
        if profile.self_id in self_ids:
            raise ValueError(f"{path}: duplicate self_id {profile.self_id}")
        if profile.gate.enabled and profile.gate_model_key is None:
            raise ValueError(f"{path}: gate.enabled requires gate_model_key")
        models = profile.llm or global_config.llm_models
        for field, key in (
            ("chat_model_key", profile.chat_model_key),
            ("gate_model_key", profile.gate_model_key),
            ("worker_model_key", profile.worker_model_key),
        ):
            if key is not None and key not in models:
                location = "llm" if profile.llm else "llm or legacy global llm_models"
                raise ValueError(f"{path}: unknown {field} {key!r} in {location}")
        profiles.append(profile)
        self_ids.add(profile.self_id)
    return profiles
