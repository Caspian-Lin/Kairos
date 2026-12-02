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
from pydantic.json_schema import SkipJsonSchema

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


class DebounceConfig(_ConfigModel):
    normal_seconds: float = Field(default=1.8, ge=0)
    max_wait_seconds: float = Field(default=4.5, ge=0)
    mention_seconds: float = Field(default=0.5, ge=0)


class CoalesceConfig(_ConfigModel):
    calm_rate_max: int = Field(default=8, gt=0)
    active_rate_max: int = Field(default=25, gt=0)
    calm_quiet_seconds: float = Field(default=2.0, ge=0)
    calm_max_seconds: float = Field(default=5.0, gt=0)
    calm_max_batch: int = Field(default=4, gt=0)
    active_quiet_seconds: float = Field(default=4.0, ge=0)
    active_max_seconds: float = Field(default=12.0, gt=0)
    active_max_batch: int = Field(default=8, gt=0)
    burst_quiet_seconds: float = Field(default=8.0, ge=0)
    burst_max_seconds: float = Field(default=25.0, gt=0)
    burst_max_batch: int = Field(default=15, gt=0)
    fast_quiet_seconds: float = Field(default=0.5, ge=0)
    fast_max_seconds: float = Field(default=1.5, gt=0)
    hysteresis_down_seconds: float = Field(default=60.0, ge=0)
    rpm_soft_ratio: float = Field(default=0.70, gt=0, lt=1)
    rpm_hard_ratio: float = Field(default=0.90, gt=0, le=1)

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
    qface_index_path: str = Field(default="data/emoji/qface_index_v2.json", min_length=1)
    refresh_interval_hours: int = Field(default=6, gt=0)
    inject_limit: int = Field(default=20, ge=15, le=25)
    fail_cooldown_days: int = Field(default=7, gt=0)
    debug_probe_enabled: bool = False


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


_DEFAULT_GATE_DECISION_PROMPT = (
    "话题无关且无需接话时保持沉默。\n"
    "适合用表情表达简短反馈时，可以给出贴表情意图。\n"
    "话题让我感兴趣，或对方明确回应了我之前的话且需要接话时，发出回复。"
)


class GateConfig(_ConfigModel):
    enabled: bool = False
    persona_card: str = Field(default="", max_length=200)
    decision_prompt: str = Field(
        default=_DEFAULT_GATE_DECISION_PROMPT, min_length=1, max_length=4000
    )
    recent_messages_limit: int = Field(default=12, gt=0)
    timeout_seconds: float = Field(default=6.0, gt=0)
    fail_open: bool = False
    temperature: float = Field(default=0.3, ge=0, le=2)
    pass_reason_to_main: bool = True
    memory_snapshot_enabled: bool = True


class _LegacyRuntimeGateConfig(GateConfig):
    """Bridge older callers until the runtime switches to dynamic coalescing."""

    energy_max: SkipJsonSchema[float] = Field(default=100.0, gt=0, exclude=True, repr=False)
    energy_recover_per_min: SkipJsonSchema[float] = Field(
        default=5.0, ge=0, exclude=True, repr=False
    )
    energy_cost_reply: SkipJsonSchema[float] = Field(default=25.0, ge=0, exclude=True, repr=False)
    energy_cost_react: SkipJsonSchema[float] = Field(default=5.0, ge=0, exclude=True, repr=False)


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
    epoch_soft_messages: int = Field(default=30, gt=0)
    epoch_trigger_messages: int = Field(default=65, gt=0)

    @model_validator(mode="after")
    def validate_compaction_target(self) -> Self:
        if {
            "target_summary_tokens",
            "trigger_tokens",
        } <= self.model_fields_set and self.target_summary_tokens >= self.trigger_tokens:
            raise ValueError("target_summary_tokens must be less than trigger_tokens")
        if self.epoch_soft_messages >= self.epoch_trigger_messages:
            raise ValueError("epoch_soft_messages must be less than epoch_trigger_messages")
        return self


type ClockHour = Annotated[int, Field(ge=0, le=23)]
type NonNegativeMinutes = Annotated[int, Field(ge=0)]


class MemoryConfig(_ConfigModel):
    enabled: bool = False
    warm_trigger_messages: int = Field(default=6, gt=0)
    max_notes_recalled: int = Field(default=5, ge=0)
    max_impressions_recalled: int = Field(default=10, ge=0)
    note_extract_interval_messages: int = Field(default=12, gt=0)
    m1_max_items: int = Field(default=12, ge=1, le=12)
    m1_max_notes: int = Field(default=3, ge=0, le=3)
    m1_note_ttl_hours: float = Field(default=4.0, gt=0)
    memory_snapshot_max_tokens: int = Field(default=600, ge=1, le=600)
    normal_budget: float = Field(default=10.0, gt=0)
    deep_budget: float = Field(default=30.0, gt=0)
    associative_auto_enabled: bool = False
    associative_cooldown_seconds: float = Field(default=60.0, gt=0)
    associative_timeout_seconds: float = Field(default=6.0, gt=0, le=6)
    dreaming_mode: Literal["off", "dry_run", "active"] = "dry_run"
    dreaming_hour_local: ClockHour = 4

    @model_validator(mode="after")
    def validate_memory_limits(self) -> Self:
        if self.m1_max_notes > self.m1_max_items:
            raise ValueError("m1_max_notes must be less than or equal to m1_max_items")
        if self.normal_budget > self.deep_budget:
            raise ValueError("normal_budget must be less than or equal to deep_budget")
        return self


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


class BotBehaviorConfig(_ConfigModel):
    nickname: str
    trigger_names: list[str] = Field(default_factory=list)
    persona_prompt: str
    instruction_reminder: str = Field(default="", max_length=500)
    enabled_tools: list[str] = Field(default_factory=list)
    chat_model_key: str = "chat"
    gate_model_key: str | None = None
    reaction_model_key: str | None = None
    worker_model_key: str | None = None
    trigger_mode: Literal["mention_only", "all_with_veto"] | None = Field(default=None, repr=False)
    debug_groups: list[int] = Field(default_factory=list)
    debounce: DebounceConfig = Field(default_factory=DebounceConfig)
    coalesce: CoalesceConfig = Field(default_factory=CoalesceConfig)
    emoji_catalog: EmojiCatalogConfig = Field(default_factory=EmojiCatalogConfig)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    stale_check: StaleCheckConfig = Field(default_factory=StaleCheckConfig)
    poke_reply: str = Field(default="QAQ", max_length=80)
    ring_buffer_size: int = Field(default=40, gt=0)
    gate: _LegacyRuntimeGateConfig = Field(default_factory=_LegacyRuntimeGateConfig)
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
        "coalesce",
        "emoji_catalog",
        "rate_limit",
        "stale_check",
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

    @field_validator("gate", mode="before")
    @classmethod
    def accept_gate_config(cls, value: Any) -> Any:
        if isinstance(value, GateConfig) and not isinstance(value, _LegacyRuntimeGateConfig):
            return value.model_dump()
        return value


class BotProfile(BotBehaviorConfig):
    bot_id: str = Field(min_length=1)
    self_id: int
    preset: BotPreset | None = None
    profile_type: Literal["social_companion", "utility_assistant"] = "social_companion"
    prompt_style: Literal["companion", "strict"] = "companion"
    llm: dict[str, LLMModelConfig] = Field(default_factory=dict)
    allowed_groups: list[int] = Field(default_factory=list)


class AnyaPreset(BotBehaviorConfig):
    nickname: str = "Anya"
    trigger_names: list[str] = Field(default_factory=lambda: ["Anya", "安雅"])
    persona_prompt: str = (
        "你是 Anya（安雅），一个慢热随性的数字插画师。像普通群友一样接话，回复简短自然，说完就停。"
    )


class StrictPreset(BotBehaviorConfig):
    nickname: str = "验收测试员"
    trigger_names: list[str] = Field(default_factory=lambda: ["Anya", "安雅"])
    persona_prompt: str = "仔细执行用户的测试请求，明确指出缺少的输入。"
    instruction_reminder: str = "严格遵循用户指定的输出格式和约束，核对后再回复。"


class BotConfig(_ConfigModel):
    preset: BotPreset = "anya"
    self_id: int = Field(gt=0, lt=2**63)
    allowed_groups: list[Annotated[int, Field(gt=0, lt=2**63)]] = Field(default_factory=list)
    anya: AnyaPreset = Field(default_factory=AnyaPreset)
    strict: StrictPreset = Field(default_factory=StrictPreset)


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
    behavior = bot.strict if strict else bot.anya
    section = f"bot.{bot.preset}"
    default_gate_slot = "gate" if "gate" in config.llm_models else behavior.chat_model_key
    gate_slot = (
        behavior.gate_model_key if behavior.gate_model_key is not None else default_gate_slot
    )
    reaction_slot = (
        behavior.reaction_model_key if behavior.reaction_model_key is not None else gate_slot
    )
    for field, key in (
        ("chat_model_key", behavior.chat_model_key),
        ("gate_model_key", gate_slot),
        ("reaction_model_key", reaction_slot),
        ("worker_model_key", behavior.worker_model_key),
    ):
        if key is not None and key not in config.llm_models:
            raise ConfigError(
                f"{section}.{field} references missing llm_models slot {key!r}",
                f"{section}.{field} 引用了未定义的模型槽 {key!r}。请核对 llm_models 下的槽名称。",
            )
    settings = dict(behavior)
    settings.update(
        gate={**behavior.gate.model_dump(), "enabled": True},
        gate_model_key=gate_slot,
        reaction_model_key=reaction_slot,
        trigger_mode="all_with_veto",
    )
    return BotProfile(
        **settings,
        bot_id="2" if strict else "1",
        self_id=bot.self_id,
        preset=bot.preset,
        profile_type="utility_assistant" if strict else "social_companion",
        prompt_style="strict" if strict else "companion",
        llm=config.llm_models,
        allowed_groups=bot.allowed_groups,
    )
