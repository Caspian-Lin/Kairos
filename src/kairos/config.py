"""Typed runtime settings loaded from YAML."""

import logging
import os
import re
from pathlib import Path
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

_ENV_PLACEHOLDER = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")

type LLMProvider = Literal[
    "openai", "openai_compatible", "anthropic", "opencode_go", "google_ai_studio"
]
type LLMAPIFormat = Literal[
    "openai_chat_completions", "openai_responses", "anthropic_messages", "gemini_generate_content"
]
type LLMThinkingLevel = Literal["minimal", "low", "medium", "high"]
type BotPreset = Literal["anya", "strict"]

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
    remote_url: str | None = None

    @field_validator("remote_url")
    @classmethod
    def validate_remote_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            url = urlsplit(value)
            if (
                url.scheme == "wss"
                and url.hostname
                and url.username is None
                and url.port != 0
                and not url.query
                and not url.fragment
            ):
                return value
        except ValueError:
            pass
        raise ValueError("remote_url must be a WSS URL without credentials, query or fragment")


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
    rpm_limit: int | None = Field(default=None, gt=0)
    temperature: float | None = None
    max_tokens: int | None = Field(default=None, gt=0)
    reasoning_model: bool = False
    thinking_level: LLMThinkingLevel | None = None
    stream: bool | None = None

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

    @field_validator("level")
    @classmethod
    def validate_level(cls, value: str) -> str:
        if value.upper() not in logging.getLevelNamesMapping():
            raise ValueError("logging.level must be a standard Python log level")
        return value


class AdminUIConfig(_ConfigModel):
    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = Field(default=8081, ge=0, le=65535)
    access_token: str | None = Field(default=None, min_length=1, repr=False)
    log_buffer_size: int = Field(default=500, ge=50, le=5000)
    trace_buffer_size: int = Field(default=100, ge=20, le=1000)

    @model_validator(mode="after")
    def validate_loopback(self) -> Self:
        if self.enabled and self.host != "127.0.0.1":
            raise ValueError("admin_ui.host must be 127.0.0.1 when enabled")
        return self


class CoalesceConfig(_ConfigModel):
    calm_rate_max: int = Field(gt=0)
    active_rate_max: int = Field(gt=0)
    calm_quiet_seconds: float = Field(ge=0)
    calm_max_seconds: float = Field(gt=0)
    calm_max_batch: int = Field(gt=0)
    active_quiet_seconds: float = Field(ge=0)
    active_max_seconds: float = Field(gt=0)
    active_max_batch: int = Field(gt=0)
    burst_quiet_seconds: float = Field(ge=0)
    burst_max_seconds: float = Field(gt=0)
    burst_max_batch: int = Field(gt=0)
    fast_quiet_seconds: float = Field(ge=0)
    fast_max_seconds: float = Field(gt=0)
    hysteresis_down_seconds: float = Field(ge=0)
    rpm_soft_ratio: float = Field(gt=0, lt=1)
    rpm_hard_ratio: float = Field(gt=0, le=1)

    @model_validator(mode="after")
    def validate_tiers(self) -> Self:
        if self.calm_rate_max >= self.active_rate_max:
            raise ValueError("calm_rate_max must be less than active_rate_max")
        if self.rpm_soft_ratio >= self.rpm_hard_ratio:
            raise ValueError("rpm_soft_ratio must be less than rpm_hard_ratio")
        for tier, quiet, maximum in (
            ("calm", self.calm_quiet_seconds, self.calm_max_seconds),
            ("active", self.active_quiet_seconds, self.active_max_seconds),
            ("burst", self.burst_quiet_seconds, self.burst_max_seconds),
            ("fast", self.fast_quiet_seconds, self.fast_max_seconds),
        ):
            if quiet > maximum:
                raise ValueError(
                    f"{tier}_quiet_seconds must be less than or equal to {tier}_max_seconds"
                )
        return self


class EmojiCatalogConfig(_ConfigModel):
    qface_index_path: str = Field(min_length=1)
    refresh_interval_hours: int = Field(gt=0)
    inject_limit: int = Field(gt=0)
    fail_cooldown_days: int = Field(gt=0)
    whitelist_limit: int = Field(default=16, ge=8, le=24)


class ReactionCooldownConfig(_ConfigModel):
    window_seconds: float = Field(default=300.0, gt=0)
    max_per_window: int = Field(default=2, gt=0)
    min_human_messages_between: int = Field(default=3, ge=0)
    same_emoji_cooldown_seconds: float = Field(default=600.0, ge=0)
    max_per_turn: int = Field(default=1, gt=0)


class RateLimitConfig(_ConfigModel):
    peer_bot_max_turns: int = Field(ge=0)


class StaleCheckConfig(_ConfigModel):
    direct_max_delta: int = Field(ge=0)
    reply_max_delta: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_delta_limits(self) -> Self:
        if self.direct_max_delta > self.reply_max_delta:
            raise ValueError("direct_max_delta must be less than or equal to reply_max_delta")
        return self


class GateConfig(_ConfigModel):
    """Runtime settings for the gate call and reaction history."""

    enabled: bool = False
    enable_gate_reactions: bool = False
    decision_prompt: str = ""
    recent_messages_limit: int = Field(gt=0)
    timeout_seconds: float = Field(gt=0)
    first_text_timeout_seconds: float = Field(gt=0)
    response_headers_retries: int = Field(ge=0)
    fail_open: bool = False
    pass_reason_to_main: bool = False


class CompactionConfig(_ConfigModel):
    enabled: bool = False
    input_token_budget: int = Field(gt=0)
    trigger_tokens: int = Field(gt=0)
    target_summary_tokens: int = Field(gt=0)
    max_retries: int = Field(gt=0)
    keep_recent_messages: int = Field(gt=0)
    max_persisted_summaries: int = Field(gt=0)
    epoch_soft_messages: int = Field(gt=0)
    epoch_trigger_messages: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_compaction_target(self) -> Self:
        if self.trigger_tokens > self.input_token_budget:
            raise ValueError("trigger_tokens must be less than or equal to input_token_budget")
        if self.target_summary_tokens >= self.trigger_tokens:
            raise ValueError("target_summary_tokens must be less than trigger_tokens")
        if self.epoch_soft_messages >= self.epoch_trigger_messages:
            raise ValueError("epoch_soft_messages must be less than epoch_trigger_messages")
        return self


type ClockHour = Annotated[int, Field(ge=0, le=23)]
type NonNegativeMinutes = Annotated[int, Field(ge=0)]


class ManagedLocalServiceConfig(_ConfigModel):
    enabled: bool = False
    command: list[str] = Field(default_factory=list)
    cwd: str = ""
    health_url: str = ""
    startup_timeout_seconds: float = Field(default=30.0, gt=0)
    idle_shutdown_seconds: float = Field(default=1800.0, ge=0)
    shutdown_grace_seconds: float = Field(default=3.0, gt=0)

    @model_validator(mode="after")
    def validate_service(self) -> Self:
        if self.enabled and (not self.command or not self.command[0].strip()):
            raise ValueError("enabled managed_service requires a command")
        if not self.health_url and not self.enabled:
            return self
        error = "managed_service health_url must be a loopback HTTP URL without credentials, query or fragment"
        if any(char.isspace() or ord(char) <= 32 or char in "\\?#\x7f" for char in self.health_url):
            raise ValueError(error)
        try:
            url = urlsplit(self.health_url)
            if (
                url.scheme == "http"
                and re.fullmatch(
                    r"(?:127\.0\.0\.1|localhost|\[::1\])(?::[0-9]+)?", url.netloc, re.IGNORECASE
                )
                and url.port != 0
            ):
                return self
        except ValueError:
            pass
        raise ValueError(error)


class EmbeddingConfig(_ConfigModel):
    enabled: bool = False
    provider: Literal["openai_compatible", "zhipu"] = "openai_compatible"
    base_url: str = "https://open.bigmodel.cn/api/paas/v4/embeddings"
    api_key: str = Field(default="", repr=False)
    model: str = "embedding-3"
    dimensions: int | None = Field(default=512, gt=0)
    query_prefix: str = ""
    max_input_chars: int = Field(default=1200, ge=64)
    min_similarity: float = Field(default=0.56, ge=0.0, le=1.0)
    timeout_seconds: float = Field(default=5.0, gt=0)
    max_retries: int = Field(default=1, ge=0)
    batch_size: int = Field(default=16, gt=0, le=64)
    managed_service: ManagedLocalServiceConfig = Field(default_factory=ManagedLocalServiceConfig)

    @field_validator("base_url")
    @classmethod
    def validate_base_url(cls, value: str) -> str:
        value = value.strip()
        if value:
            _validate_activity_url(value)
            if "?" in value or "#" in value:
                raise ValueError("base_url must omit query and fragment")
            try:
                if not any(char.isspace() for char in value) and urlsplit(value).port != 0:
                    return value
            except ValueError:
                pass
            raise ValueError("base_url must be an absolute HTTP(S) URL with a valid port")
        return value


class M2Config(_ConfigModel):
    """Recall limits and traversal budgets. Zero recall counts omit that source."""

    isolation_mode: Literal["strict_group", "scoped_shared"] = "strict_group"
    warm_trigger_messages: int = Field(default=0, ge=0)
    max_notes_recalled: int = Field(ge=0)
    max_impressions_recalled: int = Field(ge=0)
    normal_budget: float = Field(gt=0)
    deep_budget: float = Field(gt=0)
    on_demand_recall_enabled: bool = True
    on_demand_timeout_seconds: float = Field(default=2.0, gt=0)
    deep_recall_mode: Literal["action", "tool", "off"] = "action"
    embedding: EmbeddingConfig = Field(default_factory=EmbeddingConfig)


class MemoryConfig(M2Config):
    enabled: bool = False
    note_extract_interval_messages: int = Field(gt=0)
    idle_extract_seconds: float = Field(default=1800.0, ge=0)
    idle_extract_min_messages: int = Field(default=6, gt=0)
    m1_max_items: int = Field(gt=0)
    m1_max_staged_items: int = Field(default=500, gt=0)
    m1_max_notes: int = Field(ge=0)
    note_max_chars: int = Field(gt=0)
    snapshot_enabled: bool = False
    m1_note_ttl_hours: float = Field(gt=0)
    memory_snapshot_max_tokens: int = Field(gt=0)
    associative_auto_enabled: bool = False
    associative_cooldown_seconds: float = Field(gt=0)
    attribution_poll_seconds: float = Field(gt=0)
    associative_hint_max_chars: int = Field(gt=0)
    associative_timeout_seconds: float = Field(gt=0)
    dreaming_mode: Literal["off", "dry_run", "active"] = "off"
    dreaming_hour_local: ClockHour

    @model_validator(mode="after")
    def validate_memory_limits(self) -> Self:
        if self.m1_max_notes > self.m1_max_items:
            raise ValueError("m1_max_notes must be less than or equal to m1_max_items")
        if self.normal_budget > self.deep_budget:
            raise ValueError("normal_budget must be less than or equal to deep_budget")
        return self


class OnlineGreetingsConfig(_ConfigModel):
    """Optional status messages by local time. Empty means no message for the period."""

    morning: str = ""
    midday: str = ""
    evening: str = ""


class ScheduleConfig(_ConfigModel):
    enabled: bool = False
    timezone: str
    sleep_hours: tuple[ClockHour, ClockHour]
    browsing_interval_minutes: int = Field(gt=0)
    wake_on_direct_address: bool = False
    online_greetings: OnlineGreetingsConfig = Field(default_factory=OnlineGreetingsConfig)

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError("timezone must name an installed IANA time zone") from exc
        return value


class MediaConfig(_ConfigModel):
    recall_limit: int = Field(default=4, ge=0, le=200)
    sticker_collect_enabled: bool = False
    sticker_review_model: str = ""
    sticker_collect_cooldown_seconds: float = Field(default=60.0, ge=0)
    web_find_ttl_hours: int = Field(default=336, gt=0)


class WorkspaceConfig(_ConfigModel):
    media: MediaConfig = Field(default_factory=MediaConfig)
    enabled: bool = False
    root_dir: str = Field(min_length=1)
    max_file_bytes: int = Field(gt=0)
    max_total_bytes: int = Field(gt=0)
    max_files: int = Field(gt=0)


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
    max_daily_shares_per_group: int = Field(ge=0)
    min_share_gap_hours: float = Field(ge=0)
    quiet_window_minutes: tuple[NonNegativeMinutes, NonNegativeMinutes]
    min_interest_score: float = Field(ge=0, le=10)
    default_ttl_hours: int = Field(gt=0)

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
    provider: Literal["", "openai_compatible"] = ""
    base_url: str | None = Field(default=None, repr=False)
    api_key: str = Field(default="", repr=False, exclude=True)
    model: str = ""
    cooldown_minutes: int = Field(ge=0)
    timeout_seconds: float = Field(gt=0)

    @field_validator("base_url")
    @classmethod
    def validate_base_url(cls, value: str | None) -> str | None:
        if value:
            _validate_activity_url(value)
            if urlsplit(value).query or urlsplit(value).fragment:
                raise ValueError("base_url must omit query and fragment")
        return value

    @model_validator(mode="after")
    def validate_enabled_model(self) -> Self:
        if self.enabled and not (self.provider and self.base_url and self.model):
            raise ValueError("enabled image_gen requires provider, base_url and model")
        return self


class SystemRemindersConfig(_ConfigModel):
    """Runtime prompts projected from the owning stages."""

    l1c: str = ""
    l2: str = ""


class StageSystemRules(_ConfigModel):
    """Independent system rules for each stage that calls a model."""

    l1b: str = ""
    l1c: str = ""
    l2: str = ""
    l4a: str = ""
    l4b: str = ""
    l4c: str = ""
    l4d: str = ""


class WebSubAgentConfig(_ConfigModel):
    enabled: bool = False
    model: str = ""
    provider: Literal["tavily", "custom_http"] = "tavily"
    base_url: str | None = None
    api_key: str = Field(default="", repr=False, exclude=True)
    max_turns: int = Field(default=8, gt=0)
    max_fetches: int = Field(default=5, ge=0)
    timeout_seconds: float = Field(default=60.0, gt=0)
    skill_path: str = ""
    fallback_ack: str = "我去查一下，稍等。"


_DEFAULT_DRAW_SERVER_MODEL = "sd-cpp-local"


class DrawSubAgentConfig(_ConfigModel):
    enabled: bool = False
    autonomous_cooldown_seconds: float = Field(default=3600.0, ge=0)
    model: str = ""
    backend: Literal["sd_cpp_server", "sd_cpp_cli"] = "sd_cpp_server"
    endpoint: str = "http://127.0.0.1:17860"
    server_model: str = Field(default=_DEFAULT_DRAW_SERVER_MODEL, min_length=1)
    managed_service: ManagedLocalServiceConfig = Field(default_factory=ManagedLocalServiceConfig)
    require_empty_loras: bool = True
    default_width: int = Field(default=512, ge=256, multiple_of=64)
    default_height: int = Field(default=512, ge=256, multiple_of=64)
    max_width: int = Field(default=1024, ge=256, multiple_of=64)
    max_height: int = Field(default=1024, ge=256, multiple_of=64)
    default_steps: int = Field(default=20, gt=0)
    max_steps: int = Field(default=40, gt=0)
    default_cfg_scale: float = Field(default=3.0, gt=0)
    per_generation_timeout_seconds: float = Field(default=120.0, gt=0)
    max_generations: int = Field(default=3, gt=0)
    max_turns: int = Field(default=10, gt=0)
    timeout_seconds: float = Field(default=300.0, gt=0)
    skill_path: str = ""
    note_path: str = ""
    note_max_chars: int = Field(default=4000, gt=0)
    fallback_ack: str = "我去画一张，稍等一下。"

    @field_validator("endpoint")
    @classmethod
    def validate_endpoint(cls, value: str) -> str:
        error = "Drawing endpoint must be an absolute HTTP(S) URL without credentials, query or fragment"
        if any(char.isspace() or ord(char) <= 32 or char in "\\?#\x7f" for char in value):
            raise ValueError(error)
        try:
            url = urlsplit(value)
            if (
                url.scheme in {"http", "https"}
                and url.hostname
                and url.username is None
                and url.port != 0
            ):
                return value.rstrip("/")
        except ValueError:
            pass
        raise ValueError(error)

    @model_validator(mode="after")
    def validate_generation_bounds(self) -> Self:
        if (
            self.default_width > self.max_width
            or self.default_height > self.max_height
            or self.default_steps > self.max_steps
        ):
            raise ValueError("Draw defaults must fit within the configured maxima")
        return self


class SubAgentsConfig(_ConfigModel):
    enabled: bool = False
    model: str = ""
    max_concurrent_web_per_group: int = Field(default=2, gt=0)
    max_concurrent_draw_per_group: int = Field(default=1, gt=0)
    job_ttl_minutes: int = Field(default=15, gt=0)
    workspace_keep_recent: int = Field(default=20, ge=0)
    web: WebSubAgentConfig = Field(default_factory=WebSubAgentConfig)
    draw: DrawSubAgentConfig = Field(default_factory=DrawSubAgentConfig)


class BotProfile(_ConfigModel):
    """Validated runtime settings. The file-facing schema is BotPresetConfig."""

    bot_id: str = Field(min_length=1)
    self_id: int
    preset: BotPreset
    profile_type: Literal["social_companion", "utility_assistant"]
    prompt_style: Literal["companion", "strict"]
    nickname: str = ""
    system_rules: StageSystemRules = Field(default_factory=StageSystemRules)
    persona_prompt: str = ""
    system_reminders: SystemRemindersConfig = Field(default_factory=SystemRemindersConfig)
    enabled_tools: list[str] = Field(default_factory=list)
    trigger_names: list[str] = Field(default_factory=list)
    debug_groups: list[int] = Field(default_factory=list)
    allowed_groups: list[int] = Field(default_factory=list)
    group_names: dict[int, str] = Field(default_factory=dict)
    llm: dict[str, LLMModelConfig] = Field(default_factory=dict)
    chat_model_key: str
    action_protocol: Literal["text_tags", "native_tools"] = "text_tags"
    subagents: SubAgentsConfig = Field(default_factory=SubAgentsConfig)
    gate_model_key: str | None = None
    reaction_model_key: str | None = None
    worker_model_key: str | None = None
    attribution_model_key: str | None = None
    association_model_key: str | None = None
    dreaming_model_key: str | None = None
    activity_model_key: str | None = None
    trigger_mode: Literal["mention_only", "all_with_veto"] | None = Field(default=None, repr=False)
    poke_reply: str = ""
    ring_buffer_size: int = Field(gt=0)
    reaction_timeout_seconds: float = Field(gt=0)
    reply_max_bubbles: int = Field(gt=0)
    reply_similarity_threshold: float = Field(ge=0, le=1)
    empty_reply_fallback: str = ""
    coalesce: CoalesceConfig
    emoji_catalog: EmojiCatalogConfig
    reaction_cooldown: ReactionCooldownConfig = Field(default_factory=ReactionCooldownConfig)
    rate_limit: RateLimitConfig
    stale_check: StaleCheckConfig
    gate: GateConfig
    compaction: CompactionConfig
    memory: MemoryConfig
    schedule: ScheduleConfig
    workspace: WorkspaceConfig
    activity: ActivityConfig
    image_gen: ImageGenConfig

    def model_slots(self) -> dict[str, str | None]:
        """Explicit model assignments by execution stage."""
        slots: dict[str, str | None] = {
            "l2": self.chat_model_key,
            "l1b": self.gate_model_key,
            "l1c": self.reaction_model_key,
            "l4a": self.worker_model_key,
            "l4b": self.attribution_model_key,
            "l4c": self.association_model_key,
            "l4d": self.dreaming_model_key,
            "activity": self.activity_model_key,
        }
        if self.subagents.enabled:
            if self.subagents.model:
                slots["subagents"] = self.subagents.model
            if self.subagents.web.enabled and self.subagents.web.model:
                slots["subagents_web"] = self.subagents.web.model
            if self.subagents.draw.enabled and self.subagents.draw.model:
                slots["subagents_draw"] = self.subagents.draw.model
        return slots


class L1aConfig(_ConfigModel):
    """Deterministic admission. Trigger names match case-insensitively."""

    trigger_names: list[str] = Field(default_factory=list)
    ambient_without_gate: bool = False
    peer_bot_max_turns: int = Field(ge=0)
    poke_reply: str = ""

    @field_validator("trigger_names")
    @classmethod
    def clean_trigger_names(cls, values: list[str]) -> list[str]:
        unique: dict[str, str] = {}
        for raw in values:
            if name := raw.strip():
                unique.setdefault(name.casefold(), name)
        return list(unique.values())


class L1bConfig(_ConfigModel):
    """Model gate. Timeouts are seconds. Retries apply only before response headers."""

    enabled: bool = False
    enable_gate_reactions: bool = False
    model: str = ""
    system_rules: str = ""
    reminder: str = ""
    timeout_seconds: float = Field(gt=0)
    first_text_timeout_seconds: float = Field(gt=0)
    response_headers_retries: int = Field(ge=0)
    fail_open: bool = False
    pass_reason_to_main: bool = False

    @model_validator(mode="after")
    def validate_model_slot(self) -> Self:
        if self.enabled and not self.model:
            raise ValueError("enabled L1-b requires an explicit model slot")
        return self


class L1cConfig(_ConfigModel):
    """Reaction mapping. An empty model assignment skips the model call."""

    model: str = ""
    system_rules: str = ""
    reminder: str = ""
    timeout_seconds: float = Field(gt=0)
    recent_messages_limit: int = Field(gt=0)
    catalog: EmojiCatalogConfig
    cooldown: ReactionCooldownConfig = Field(default_factory=ReactionCooldownConfig)


class L2Config(_ConfigModel):
    """Main model, tools and output handling. Similarity is between zero and one."""

    model: str = Field(min_length=1)
    action_protocol: Literal["text_tags", "native_tools"] = "text_tags"
    system_rules: str = ""
    reminder: str = ""
    enabled_tools: list[str] = Field(default_factory=list)
    debug_groups: list[int] = Field(default_factory=list)
    max_reply_bubbles: int = Field(gt=0)
    repeat_similarity_threshold: float = Field(ge=0, le=1)
    empty_reply_fallback: str = ""


class L4aConfig(CompactionConfig):
    """Epoch compaction and extraction. An empty model disables model extraction."""

    model: str = ""
    system_rules: str = ""
    note_extract_interval_messages: int = Field(gt=0)
    idle_extract_seconds: float = Field(default=1800.0, ge=0)
    idle_extract_min_messages: int = Field(default=6, gt=0)


class L4bConfig(_ConfigModel):
    """Post-reply attribution. Poll interval in seconds."""

    model: str = ""
    system_rules: str = ""
    poll_seconds: float = Field(gt=0)


class L4cConfig(_ConfigModel):
    """Background association. Intervals are seconds and hint length is in characters."""

    model: str = ""
    system_rules: str = ""
    auto_enabled: bool = False
    cooldown_seconds: float = Field(gt=0)
    timeout_seconds: float = Field(gt=0)
    hint_max_chars: int = Field(gt=0)


class L4dConfig(_ConfigModel):
    """Dreaming applies writes in active mode and previews them in dry_run."""

    model: str = ""
    system_rules: str = ""
    mode: Literal["off", "dry_run", "active"] = "off"
    hour_local: ClockHour


class M0Config(_ConfigModel):
    """Configured size of the live message buffer."""

    ring_buffer_size: int = Field(gt=0)


class M1Config(_ConfigModel):
    """Working memory capacities. A zero note count disables note storage."""

    enabled: bool = False
    max_items: int | None = Field(default=None, gt=0)
    max_staged_items: int = Field(default=500, gt=0)
    max_notes: int = Field(ge=0)
    note_max_chars: int = Field(gt=0)
    note_ttl_hours: float = Field(gt=0)
    snapshot_max_tokens: int = Field(gt=0)
    snapshot_enabled: bool = False


class ActivityStageConfig(ActivityConfig):
    model: str = ""


class BotPresetConfig(_ConfigModel):
    """Every effective preset uses the same stage layout."""

    nickname: str = ""
    persona_prompt: str = ""
    l0: CoalesceConfig
    l1a: L1aConfig
    l1b: L1bConfig
    l1c: L1cConfig
    l2: L2Config
    l3: StaleCheckConfig
    l4a: L4aConfig
    l4b: L4bConfig
    l4c: L4cConfig
    l4d: L4dConfig
    m0: M0Config
    m1: M1Config
    m2: M2Config
    schedule: ScheduleConfig
    workspace: WorkspaceConfig
    activity: ActivityStageConfig
    image_gen: ImageGenConfig
    subagents: SubAgentsConfig = Field(default_factory=SubAgentsConfig)

    @property
    def m1_max_items(self) -> int:
        if self.m1.max_items is None:
            return 2 * self.m0.ring_buffer_size
        return self.m1.max_items

    @model_validator(mode="after")
    def validate_memory_bounds(self) -> Self:
        if self.m1.max_notes > self.m1_max_items:
            raise ValueError("m1.max_notes must be less than or equal to m1.max_items")
        if self.m2.normal_budget > self.m2.deep_budget:
            raise ValueError("m2.normal_budget must be less than or equal to m2.deep_budget")
        return self


class BotConfig(_ConfigModel):
    preset: BotPreset
    self_id: int = Field(gt=0, lt=2**63)
    allowed_groups: list[Annotated[int, Field(gt=0, lt=2**63)]] = Field(default_factory=list)
    group_names: dict[int, str] = Field(default_factory=dict)
    anya: BotPresetConfig | None = None
    strict: BotPresetConfig | None = None


class GlobalConfig(_ConfigModel):
    postgres: PostgresConfig
    onebot_ws: OneBotWSConfig = Field(default_factory=OneBotWSConfig)
    llm_models: dict[str, LLMModelConfig] = Field(default_factory=dict)
    bot: BotConfig | None = None
    logging: LoggingConfig = Field(default_factory=LoggingConfig)
    admin_ui: AdminUIConfig = Field(default_factory=AdminUIConfig)


def _expand_env(value: Any, path: Path) -> Any:
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            name = match[1]
            try:
                return os.environ[name]
            except KeyError:
                raise ConfigError(
                    f"{path}: missing environment variable {name}",
                    f"缺少环境变量 {name}。请在 .env 中设置该变量并重新启动 Kairos。",
                ) from None

        return _ENV_PLACEHOLDER.sub(replace, value)
    if isinstance(value, dict):
        return {key: _expand_env(item, path) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_env(item, path) for item in value]
    return value


class ConfigError(ValueError):
    def __init__(self, message: str, chinese_message: str) -> None:
        super().__init__(message)
        self.chinese_message = chinese_message


class ConfigSyntaxError(ConfigError):
    def __init__(self, path: Path, error: yaml.YAMLError) -> None:
        mark = error.problem_mark if isinstance(error, yaml.MarkedYAMLError) else None
        self.line = mark.line + 1 if mark else None
        self.column = mark.column + 1 if mark else None
        location = f":{self.line}:{self.column}" if mark else ""
        detail = error.problem if isinstance(error, yaml.MarkedYAMLError) else None
        match detail:
            case "duplicate mapping key":
                guidance = "同一层级有重复的字段。请合并或删除重复设置。"
            case "too many YAML nodes after expanding aliases":
                guidance = "YAML 引用展开后的内容过大。请减少锚点和别名。"
            case _:
                guidance = "请检查此处的缩进、冒号、引号、逗号和括号。"
        super().__init__(
            f"{path}{location}: invalid YAML" + (f" ({detail})" if detail else ""),
            f"YAML 语法错误。{guidance}",
        )


class _ConfigLoader(yaml.SafeLoader):
    def compose_mapping_node(self, anchor: str | None) -> yaml.MappingNode:
        node = super().compose_mapping_node(anchor)
        seen = set()
        for key, _value in node.value:
            if isinstance(key, yaml.ScalarNode):
                identity = key.tag, key.value
                if identity in seen:
                    raise yaml.MarkedYAMLError(
                        problem="duplicate mapping key", problem_mark=key.start_mark
                    )
                seen.add(identity)
        return node

    def construct_document(self, node: yaml.Node) -> Any:
        # Count references before YAML merge processing copies any mapping entries.
        pending = [node]
        remaining = 65_535
        while pending:
            child = pending.pop()
            if isinstance(child, yaml.MappingNode):
                children = [item for pair in child.value for item in pair]
            elif isinstance(child, yaml.SequenceNode):
                children = child.value
            else:
                continue
            remaining -= len(children)
            if remaining < 0:
                raise yaml.MarkedYAMLError(
                    problem="too many YAML nodes after expanding aliases",
                    problem_mark=node.start_mark,
                )
            pending.extend(children)
        return super().construct_document(node)


def _validation_hint(error: dict[str, Any]) -> str:
    field = ".".join(map(str, error["loc"])) or "配置根节点"
    kind = error["type"]
    context = error.get("ctx", {})
    bounds = {"gt": "大于", "ge": "大于或等于", "lt": "小于", "le": "小于或等于"}
    expected_types = {
        "string_type": "字符串",
        "int_type": "整数",
        "int_parsing": "整数",
        "float_type": "数字",
        "float_parsing": "数字",
        "bool_type": "true 或 false",
        "bool_parsing": "true 或 false",
        "list_type": "列表",
        "dict_type": "键值映射",
        "model_type": "键值映射",
    }
    if kind == "missing":
        hint = "缺少必填设置。"
    elif kind == "extra_forbidden":
        hint = "这个字段不受支持。请核对字段名和所在层级。"
    elif kind == "literal_error":
        choices = str(context.get("expected", "")).replace(" or ", " 或 ")
        hint = f"请填写允许的值 {choices}。"
    elif kind in expected_types:
        hint = f"请填写{expected_types[kind]}。"
    elif bound := next((key for key in bounds if key in context), None):
        hint = f"数值须{bounds[bound]} {context[bound]}。"
    elif kind in {"string_too_short", "string_too_long"}:
        limit = context.get("min_length", context.get("max_length"))
        label = "至少" if kind == "string_too_short" else "最多"
        hint = f"字符串{label}包含 {limit} 个字符。"
    elif kind == "value_error":
        detail = str(error["msg"]).removeprefix("Value error, ")
        if " is unsupported by " in detail:
            field_value, provider = detail.split(" is unsupported by ", 1)
            hint = f"服务商 {provider} 不支持 {field_value}。请核对服务商与协议的可用组合。"
        elif detail == "openai_compatible requires base_url":
            hint = "openai_compatible 模型必须填写 base_url。"
        elif detail == "thinking_level requires gemini_generate_content":
            hint = "thinking_level 仅用于 gemini_generate_content 协议。"
        elif detail.startswith("base_url must"):
            hint = "base_url 须填写完整 HTTP 或 HTTPS 地址。凭据填入 api_key。"
        elif detail == "admin_ui.host must be 127.0.0.1 when enabled":
            hint = "启用管理台时，admin_ui.host 须填写 127.0.0.1。"
        elif detail == "logging.level must be a standard Python log level":
            hint = "可选 NOTSET、DEBUG、INFO、WARNING（WARN）、ERROR、CRITICAL（FATAL）。"
        else:
            hint = f"设置不符合要求。{detail}"
    else:
        hint = f"设置不符合要求。{error['msg']}"
    return f"{field}  {hint}"


def parse_global_config(source: str, path: Path) -> GlobalConfig:
    """Validate YAML text before starting, hot reloading, or saving it."""
    try:
        data = yaml.load(source, Loader=_ConfigLoader)
        # Expand after YAML parsing so environment values remain literal scalars.
        expanded = _expand_env(data, path)
    except yaml.YAMLError as exc:
        raise ConfigSyntaxError(path, exc) from None
    except RecursionError:
        raise ConfigError(
            f"{path}: YAML aliases or mappings are nested too deeply",
            "YAML 嵌套过深。请检查循环引用并减少锚点、别名和缩进层级。",
        ) from None
    try:
        return GlobalConfig.model_validate(expanded)
    except ValidationError as exc:
        variables: set[str] = set()
        errors = exc.errors(include_input=False, include_url=False)
        for error in errors:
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
        guidance = [_validation_hint(dict(error)) for error in errors]
        if variables:
            guidance.append(f"请同时检查 .env 中的 {', '.join(sorted(variables))}。")
        raise ConfigError(f"{path}: {exc}{hint}", "\n".join(guidance)) from None


def load_global_config(path: str | Path) -> GlobalConfig:
    """Read the infrastructure settings and Bot presets from one YAML file."""
    path = Path(path)
    return parse_global_config(path.read_text(encoding="utf-8"), path)


def load_bot_profile(config: GlobalConfig) -> BotProfile:
    """Resolve the selected preset against the shared account and model slots."""
    bot = config.bot
    if bot is None:
        raise ConfigError(
            "Set bot.self_id and bot.preset in the YAML configuration",
            "缺少 bot 配置。请填入 NapCat 登录账号 bot.self_id 和预设 bot.preset。",
        )
    strict = bot.preset == "strict"
    section = f"bot.{bot.preset}"
    behavior = bot.strict if strict else bot.anya
    if behavior is None:
        raise ConfigError(f"{section} is missing", f"缺少当前预设的配置 {section}。")

    m1, m2 = behavior.m1, behavior.m2
    l4a, l4b, l4c, l4d = behavior.l4a, behavior.l4b, behavior.l4c, behavior.l4d
    subagents = behavior.subagents
    draw = subagents.draw
    # Older YAML used draw.model for the default sd.cpp server ID.
    if (
        draw.model == _DEFAULT_DRAW_SERVER_MODEL
        and "server_model" not in draw.model_fields_set
        and draw.model not in config.llm_models
    ):
        subagents = subagents.model_copy(update={"draw": draw.model_copy(update={"model": ""})})
    profile = BotProfile(
        bot_id="2" if strict else "1",
        self_id=bot.self_id,
        preset=bot.preset,
        profile_type="utility_assistant" if strict else "social_companion",
        prompt_style="strict" if strict else "companion",
        nickname=behavior.nickname,
        system_rules=StageSystemRules(
            l1b=behavior.l1b.system_rules,
            l1c=behavior.l1c.system_rules,
            l2=behavior.l2.system_rules,
            l4a=l4a.system_rules,
            l4b=l4b.system_rules,
            l4c=l4c.system_rules,
            l4d=l4d.system_rules,
        ),
        persona_prompt=behavior.persona_prompt,
        llm=config.llm_models,
        allowed_groups=bot.allowed_groups,
        group_names=bot.group_names,
        trigger_names=behavior.l1a.trigger_names,
        trigger_mode="all_with_veto" if behavior.l1a.ambient_without_gate else "mention_only",
        rate_limit=RateLimitConfig(peer_bot_max_turns=behavior.l1a.peer_bot_max_turns),
        poke_reply=behavior.l1a.poke_reply,
        coalesce=behavior.l0,
        gate=GateConfig(
            **behavior.l1b.model_dump(exclude={"model", "reminder", "system_rules"}),
            decision_prompt=behavior.l1b.reminder,
            recent_messages_limit=behavior.l1c.recent_messages_limit,
        ),
        gate_model_key=behavior.l1b.model or None,
        reaction_model_key=behavior.l1c.model or None,
        reaction_timeout_seconds=behavior.l1c.timeout_seconds,
        emoji_catalog=behavior.l1c.catalog,
        reaction_cooldown=behavior.l1c.cooldown,
        chat_model_key=behavior.l2.model,
        action_protocol=behavior.l2.action_protocol,
        enabled_tools=behavior.l2.enabled_tools,
        debug_groups=behavior.l2.debug_groups,
        reply_max_bubbles=behavior.l2.max_reply_bubbles,
        reply_similarity_threshold=behavior.l2.repeat_similarity_threshold,
        empty_reply_fallback=behavior.l2.empty_reply_fallback,
        system_reminders=SystemRemindersConfig(l1c=behavior.l1c.reminder, l2=behavior.l2.reminder),
        stale_check=behavior.l3,
        worker_model_key=l4a.model or None,
        attribution_model_key=l4b.model or None,
        association_model_key=l4c.model or None,
        dreaming_model_key=l4d.model or None,
        compaction=CompactionConfig(**l4a.model_dump(include=set(CompactionConfig.model_fields))),
        ring_buffer_size=behavior.m0.ring_buffer_size,
        memory=MemoryConfig(
            **m2.model_dump(),
            enabled=m1.enabled,
            m1_max_items=behavior.m1_max_items,
            m1_max_staged_items=m1.max_staged_items,
            m1_max_notes=m1.max_notes,
            note_max_chars=m1.note_max_chars,
            m1_note_ttl_hours=m1.note_ttl_hours,
            memory_snapshot_max_tokens=m1.snapshot_max_tokens,
            snapshot_enabled=m1.snapshot_enabled,
            note_extract_interval_messages=l4a.note_extract_interval_messages,
            idle_extract_seconds=l4a.idle_extract_seconds,
            idle_extract_min_messages=l4a.idle_extract_min_messages,
            attribution_poll_seconds=l4b.poll_seconds,
            associative_auto_enabled=l4c.auto_enabled,
            associative_cooldown_seconds=l4c.cooldown_seconds,
            associative_timeout_seconds=l4c.timeout_seconds,
            associative_hint_max_chars=l4c.hint_max_chars,
            dreaming_mode=l4d.mode,
            dreaming_hour_local=l4d.hour_local,
        ),
        schedule=behavior.schedule,
        workspace=behavior.workspace,
        activity=ActivityConfig(**behavior.activity.model_dump(exclude={"model"})),
        activity_model_key=behavior.activity.model or None,
        image_gen=behavior.image_gen,
        subagents=subagents,
    )
    for stage, key in profile.model_slots().items():
        if key is not None and key not in config.llm_models:
            field = f"{section}.{stage.replace('subagents_', 'subagents.')}.model"
            raise ConfigError(
                f"{field} references missing llm_models slot {key!r}",
                f"{field} 引用了未定义的模型槽 {key!r}。请核对 llm_models 下的槽名称。",
            )
    return profile
