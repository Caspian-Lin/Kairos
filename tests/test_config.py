from pathlib import Path

import pytest
import yaml

from kairos.config import (
    CompactionConfig,
    ConfigSyntaxError,
    GateConfig,
    GlobalConfig,
    load_bot_profile,
    load_global_config,
)
from kairos.models import GateAction, GateDecision, GateReactIntent


def test_global_config_loads_shared_account_and_default_anya(config_tree: Path) -> None:
    config = load_global_config(config_tree)
    profile = load_bot_profile(config)

    assert config.postgres.dsn == "postgresql://test:fake@127.0.0.1/kairos_test"
    assert (config.postgres.pool_min_size, config.postgres.pool_max_size) == (2, 10)
    assert config.onebot_ws.host == "127.0.0.1"
    assert config.onebot_ws.send_timeout_seconds == 10.0
    assert config.onebot_ws.access_token == "test-ws-token"
    assert config.logging.level == "INFO"
    assert not config.admin_ui.enabled
    assert (config.admin_ui.host, config.admin_ui.port) == ("127.0.0.1", 8081)
    assert (config.admin_ui.log_buffer_size, config.admin_ui.trace_buffer_size) == (500, 100)
    assert profile.preset == "anya"
    assert profile.profile_type == "social_companion"
    assert profile.prompt_style == "companion"
    assert {name.casefold() for name in profile.trigger_names} == {"anya", "安雅"}
    assert profile.instruction_reminder == ""
    assert profile.enabled_tools == []
    model = config.llm_models[profile.chat_model_key]
    assert profile.llm == config.llm_models
    assert (model.provider, model.request_format, model.model, model.api_key) == (
        "google_ai_studio",
        "gemini_generate_content",
        "gemini-3.5-flash-lite",
        "test-gemini-key",
    )
    assert profile.bot_id == "1"
    assert profile.self_id == 10000000000000001
    assert profile.allowed_groups == []
    assert profile.debounce.normal_seconds == 1.8
    assert profile.rate_limit.peer_bot_max_turns == 2
    assert profile.stale_check.reply_max_delta == 5
    assert profile.ring_buffer_size == 40
    assert profile.gate_model_key == profile.reaction_model_key == "gate"
    assert profile.worker_model_key is None
    assert profile.gate.model_dump(exclude={"decision_prompt"}) == {
        "enabled": True,
        "persona_card": "",
        "recent_messages_limit": 12,
        "timeout_seconds": 6.0,
        "response_headers_retries": 2,
        "fail_open": False,
        "temperature": 0.3,
        "pass_reason_to_main": True,
        "memory_snapshot_enabled": True,
    }
    assert profile.compaction.model_dump() == {
        "enabled": False,
        "input_token_budget": 65536,
        "trigger_tokens": 65536,
        "target_summary_tokens": 16384,
        "max_retries": 3,
        "trigger_ratio": 0.75,
        "keep_recent_messages": 16,
        "summary_max_tokens": 300,
        "max_persisted_summaries": 3,
        "epoch_soft_messages": 30,
        "epoch_trigger_messages": 65,
    }
    assert profile.memory.model_dump() == {
        "enabled": False,
        "warm_trigger_messages": 6,
        "max_notes_recalled": 5,
        "max_impressions_recalled": 10,
        "note_extract_interval_messages": 12,
        "m1_max_items": 12,
        "m1_max_notes": 3,
        "m1_note_ttl_hours": 4.0,
        "memory_snapshot_max_tokens": 600,
        "normal_budget": 10.0,
        "deep_budget": 30.0,
        "associative_auto_enabled": False,
        "associative_cooldown_seconds": 60.0,
        "associative_timeout_seconds": 6.0,
        "dreaming_mode": "dry_run",
        "dreaming_hour_local": 4,
    }
    assert profile.coalesce.model_dump() == {
        "calm_rate_max": 8,
        "active_rate_max": 25,
        "calm_quiet_seconds": 2.0,
        "calm_max_seconds": 5.0,
        "calm_max_batch": 4,
        "active_quiet_seconds": 4.0,
        "active_max_seconds": 12.0,
        "active_max_batch": 8,
        "burst_quiet_seconds": 8.0,
        "burst_max_seconds": 25.0,
        "burst_max_batch": 15,
        "fast_quiet_seconds": 0.5,
        "fast_max_seconds": 1.5,
        "hysteresis_down_seconds": 60.0,
        "rpm_soft_ratio": 0.70,
        "rpm_hard_ratio": 0.90,
    }
    assert profile.emoji_catalog.model_dump() == {
        "qface_index_path": "data/emoji/qface_index_v2.json",
        "refresh_interval_hours": 6,
        "inject_limit": 20,
        "fail_cooldown_days": 7,
        "debug_probe_enabled": False,
    }


def test_env_expansion_preserves_literal_values(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "abc: # value with YAML punctuation"
    monkeypatch.setenv("GEMINI_API_KEY", secret)
    monkeypatch.setenv("TEST_GROUP_ID", "10000000000000002")
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["llm_models"]["chat"]["api_key"] = "prefix/${GEMINI_API_KEY}/suffix"
    settings["bot"]["allowed_groups"] = ["${TEST_GROUP_ID}"]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    config = load_global_config(config_tree)
    profile = load_bot_profile(config)
    assert config.llm_models["chat"].api_key == f"prefix/{secret}/suffix"
    assert secret not in repr(config) and secret not in repr(profile)
    assert profile.allowed_groups == [10000000000000002]


def test_missing_environment_variable(config_tree: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GEMINI_API_KEY")

    with pytest.raises(
        ValueError, match=r"global\.yaml: missing environment variable GEMINI_API_KEY"
    ):
        load_global_config(config_tree)


def test_compatible_model_slot_can_be_shared_by_chat_gate_and_worker(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["llm_models"] = {
        "chat_model": {
            "base_url": "https://proxy.invalid/v1",
            "api_key": "fixture-key",
            "model": "chat",
        }
    }
    behavior = {"chat_model_key": "chat_model"}
    settings["bot"]["anya"] = behavior
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    config = load_global_config(config_tree)
    profile = load_bot_profile(config)
    model = config.llm_models[profile.chat_model_key]
    assert profile.llm["chat_model"] == model
    assert model.request_format == "openai_chat_completions"
    assert model.request_temperature == 0.8
    assert (
        profile.gate.enabled
        and profile.gate_model_key == profile.reaction_model_key == "chat_model"
    )
    assert not (profile.compaction.enabled or profile.memory.enabled)

    behavior.update(
        gate={"enabled": True}, gate_model_key="chat_model", worker_model_key="chat_model"
    )
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    profile = load_bot_profile(load_global_config(config_tree))
    assert profile.gate.enabled
    assert profile.gate_model_key == profile.worker_model_key == "chat_model"


def test_invalid_bot_ids_name_their_env_variables(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TEST_ACCOUNT_ID", "replace-account-id")
    monkeypatch.setenv("TEST_GROUP_ID", "replace-group-id")
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"].update(self_id="${TEST_ACCOUNT_ID}", allowed_groups=["${TEST_GROUP_ID}"])
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=r"Check TEST_ACCOUNT_ID, TEST_GROUP_ID in \.env"):
        load_global_config(config_tree)


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("preset", "unknown"),
        ("preset", None),
        ("self_id", 0),
        ("self_id", 2**63),
        ("allowed_groups", [-1]),
        ("allowed_groups", [2**63]),
    ),
)
def test_invalid_bot_account_settings(config_tree: Path, field: str, value: object) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"][field] = value
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"bot\.{field}"):
        load_global_config(config_tree)


def test_bot_account_is_required_to_start_runtime(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    del settings["bot"]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ValueError, match=r"Set bot\.self_id and bot\.preset"):
        load_bot_profile(load_global_config(config_tree))


@pytest.mark.parametrize(
    ("source", "diagnostic", "location"),
    [
        ("postgres:\n  dsn: [incomplete\n", "invalid YAML", (3, 1)),
        ("bot:\n  preset: anya\n  preset: strict\n", "duplicate mapping key", (3, 3)),
    ],
)
def test_invalid_yaml_reports_line_and_column(
    config_tree: Path, source: str, diagnostic: str, location: tuple[int, int]
) -> None:
    config_tree.write_text(source, encoding="utf-8")
    with pytest.raises(ConfigSyntaxError, match=diagnostic) as error:
        load_global_config(config_tree)
    assert (error.value.line, error.value.column) == location


@pytest.mark.parametrize(
    "field", ("chat_model_key", "gate_model_key", "reaction_model_key", "worker_model_key")
)
def test_unknown_model_slot(config_tree: Path, field: str) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"] = {field: "unknown_model"}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(
        ValueError, match=rf"bot\.anya\.{field} references missing llm_models slot 'unknown_model'"
    ):
        load_bot_profile(load_global_config(config_tree))


@pytest.mark.parametrize("preset", ("anya", "strict"))
def test_preset_preserves_yaml_subsystem_settings(config_tree: Path, preset: str) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = {
        "gate": {"enabled": False, "persona_card": "爱聊烹饪", "decision_prompt": "只聊做饭"},
        "system_reminders": {"l1b": "聊做饭就接话", "l1c": "选友好的表情", "l2": "只回答做法"},
        "schedule": {"enabled": True},
        "memory": {"enabled": True},
        "activity": {"enabled": True},
        "image_gen": {"enabled": True},
        "enabled_tools": ["current_time"],
    }
    settings["bot"].update(preset=preset, **{preset: behavior})
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    profile = load_bot_profile(load_global_config(config_tree))
    assert not profile.gate.enabled
    assert profile.gate_model_key == profile.reaction_model_key == "gate"
    assert profile.gate.persona_card == "爱聊烹饪"
    assert profile.gate.decision_prompt == "只聊做饭"
    assert profile.gate_instruction == "聊做饭就接话"
    assert profile.system_reminders.model_dump() == behavior["system_reminders"]
    assert profile.schedule.enabled and profile.memory.enabled
    assert profile.activity.enabled and profile.image_gen.enabled
    assert profile.enabled_tools == ["current_time"]


def test_retired_energy_settings_are_absent_from_the_gate_contract() -> None:
    assert not any(field.startswith("energy_") for field in GateConfig.model_fields)
    assert "energy_" not in str(GlobalConfig.model_json_schema())
    with pytest.raises(ValueError, match="energy_max"):
        GateConfig.model_validate({"energy_max": 40})


def test_gate_plan_can_speak_and_react_in_the_same_turn() -> None:
    intent = GateReactIntent(target_msg_id="108", mood="笑哭")
    plan = GateDecision(action=GateAction.REACT, speak=True, react_intents=[intent])
    assert plan.action is GateAction.PASS
    assert GateDecision.model_validate_json(plan.model_dump_json()) == plan
    assert GateDecision(speak=False, react_intents=[intent]).action is GateAction.REACT
    assert GateDecision(speak=False, action=GateAction.REACT).action is GateAction.SILENT
    with pytest.raises(ValueError, match="react_intents"):
        GateDecision(speak=True, react_intents=[intent] * 3)


@pytest.mark.parametrize(("target", "emoji"), [(None, None), ("42", "76")])
def test_legacy_gate_reaction_survives_round_trip(target: str | None, emoji: str | None) -> None:
    decision = GateDecision(action=GateAction.REACT, candidate_target=target, emoji_id=emoji)
    assert GateDecision.model_validate(decision.model_dump()) == decision
    assert GateDecision.model_validate_json(decision.model_dump_json()) == decision


@pytest.mark.parametrize(
    ("section", "field", "value"),
    (
        ("gate", "persona_card", "a" * 201),
        ("gate", "recent_messages_limit", 0),
        ("gate", "timeout_seconds", 0),
        ("gate", "temperature", 2.1),
        ("coalesce", "calm_max_batch", 0),
        ("coalesce", "burst_quiet_seconds", -1),
        ("coalesce", "rpm_hard_ratio", 1.1),
        ("emoji_catalog", "inject_limit", 26),
        ("emoji_catalog", "refresh_interval_hours", 0),
        ("emoji_catalog", "fail_cooldown_days", 0),
        ("compaction", "input_token_budget", 511),
        ("compaction", "trigger_tokens", 511),
        ("compaction", "target_summary_tokens", 127),
        ("compaction", "max_retries", 0),
        ("compaction", "max_retries", 6),
        ("compaction", "trigger_ratio", 0),
        ("compaction", "trigger_ratio", 1.1),
        ("compaction", "keep_recent_messages", 0),
        ("compaction", "summary_max_tokens", 0),
        ("compaction", "max_persisted_summaries", 0),
        ("compaction", "epoch_soft_messages", 0),
        ("memory", "warm_trigger_messages", 0),
        ("memory", "max_notes_recalled", -1),
        ("memory", "max_impressions_recalled", -1),
        ("memory", "note_extract_interval_messages", 0),
        ("memory", "m1_max_items", 13),
        ("memory", "m1_max_notes", 4),
        ("memory", "memory_snapshot_max_tokens", 601),
        ("memory", "dreaming_hour_local", 24),
        ("memory", "dreaming_mode", "on"),
    ),
)
def test_config_rejects_invalid_ranges(
    config_tree: Path, section: str, field: str, value: str | float
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"] = {section: {field: value}}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"bot\.anya\.{section}\.{field}"):
        load_global_config(config_tree)


@pytest.mark.parametrize(
    ("section", "invalid", "message"),
    (
        ("coalesce", {"calm_rate_max": 25}, "calm_rate_max must be less"),
        ("coalesce", {"rpm_soft_ratio": 0.95}, "rpm_soft_ratio must be less"),
        ("coalesce", {"fast_quiet_seconds": 2.0}, "fast_quiet_seconds must be less"),
        ("compaction", {"epoch_trigger_messages": 30}, "epoch_soft_messages must be less"),
        ("memory", {"m1_max_items": 2}, "m1_max_notes must be less"),
        ("memory", {"normal_budget": 31}, "normal_budget must be less"),
    ),
)
def test_config_rejects_inconsistent_limits(
    config_tree: Path, section: str, invalid: dict, message: str
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"] = {section: invalid}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=message):
        load_global_config(config_tree)


def test_switches_preset_on_same_account_and_accepts_empty_sections(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    bot = settings["bot"]
    bot["allowed_groups"] = [10000000000000002]
    bot["anya"] = {"persona_prompt": "Anya 自定义人设"}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    companion = load_bot_profile(load_global_config(config_tree))

    sections = ("gate", "compaction", "memory", "debounce", "rate_limit", "stale_check")
    bot.update(preset="strict", strict=dict.fromkeys(sections))
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    strict = load_bot_profile(load_global_config(config_tree))
    assert companion.preset == "anya" and companion.persona_prompt == "Anya 自定义人设"
    assert strict.self_id == companion.self_id
    assert strict.allowed_groups == companion.allowed_groups == [10000000000000002]
    assert strict.llm == companion.llm
    assert strict.preset == "strict" and strict.bot_id == "2"
    assert strict.prompt_style == "strict" and strict.profile_type == "utility_assistant"
    assert strict.instruction_reminder and strict.persona_prompt != companion.persona_prompt
    for section in sections:
        assert getattr(strict, section) == getattr(companion, section)


def test_legacy_compaction_fields_can_be_loaded() -> None:
    settings = CompactionConfig(input_token_budget=1024, trigger_ratio=0.5, summary_max_tokens=60)
    assert settings.input_token_budget == 1024 and settings.trigger_ratio == 0.5
    assert settings.summary_max_tokens == 60 and settings.max_retries == 3


def test_compaction_rejects_invalid_target() -> None:
    with pytest.raises(ValueError, match="target_summary_tokens must be less"):
        CompactionConfig(trigger_tokens=1024, target_summary_tokens=1024)


def test_admin_config_resolves_token_without_showing_it(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("KAIROS_ADMIN_ACCESS_TOKEN", "test-private-token")
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["admin_ui"] = {
        "enabled": True,
        "port": 0,
        "access_token": "${KAIROS_ADMIN_ACCESS_TOKEN}",
    }
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    admin = load_global_config(config_tree).admin_ui
    assert admin.enabled and admin.port == 0
    assert admin.access_token == "test-private-token"
    assert "test-private-token" not in repr(admin)


def test_m3_blocks_default_to_disabled_and_image_key_is_private(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = dict.fromkeys(("schedule", "workspace", "activity", "image_gen"))
    settings["bot"]["anya"] = behavior
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    profile = load_bot_profile(load_global_config(config_tree))
    assert not any(
        block.enabled
        for block in (profile.schedule, profile.workspace, profile.activity, profile.image_gen)
    )
    assert profile.schedule.sleep_hours == (1, 8)
    assert profile.activity.quiet_window_minutes == (15, 45)
    monkeypatch.setenv("KAIROS_TEST_IMAGE_KEY", "private-image-key")
    behavior["image_gen"] = {"api_key": "${KAIROS_TEST_IMAGE_KEY}"}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    profile = load_bot_profile(load_global_config(config_tree))
    assert profile.image_gen.api_key == "private-image-key"
    assert "private-image-key" not in repr(profile)
    assert "api_key" not in profile.model_dump()["image_gen"]


@pytest.mark.parametrize(
    ("section", "field", "value", "error"),
    (
        ("schedule", "timezone", "Not/AZone", r"schedule\.timezone"),
        ("schedule", "sleep_hours", [24, 9], r"schedule\.sleep_hours\.0"),
        ("schedule", "browsing_interval_minutes", 0, r"schedule\.browsing_interval_minutes"),
        ("workspace", "max_files", 0, r"workspace\.max_files"),
        ("activity", "quiet_window_minutes", [45, 15], "ascending order"),
        ("activity", "min_interest_score", 11, r"activity\.min_interest_score"),
        ("activity", "rss_feeds", ["file:///tmp/rss"], r"activity\.rss_feeds"),
        ("image_gen", "timeout_seconds", 0, r"image_gen\.timeout_seconds"),
        ("image_gen", "base_url", "ftp://images.invalid", r"image_gen\.base_url"),
    ),
)
def test_m3_config_rejects_invalid_values(
    config_tree: Path, section: str, field: str, value: object, error: str
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"] = {section: {field: value}}
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        load_global_config(config_tree)
