import re
from pathlib import Path

import pytest
import yaml

from kairos.config import (
    ConfigSyntaxError,
    EmbeddingConfig,
    GateConfig,
    GlobalConfig,
    ManagedLocalServiceConfig,
    OneBotWSConfig,
    load_bot_profile,
    load_global_config,
)
from kairos.models import GateAction, GateDecision, GateReactIntent


def test_action_protocol_and_group_names_load_with_and_without_new_fields(
    config_tree: Path,
) -> None:
    config = yaml.safe_load(config_tree.read_text())
    l2 = config["bot"]["anya"]["l2"]
    l2.pop("action_protocol")
    config["bot"].pop("group_names")
    profile = load_bot_profile(GlobalConfig.model_validate(config))
    assert profile.action_protocol == "text_tags" and profile.group_names == {}
    l2["action_protocol"] = "native_tools"
    config["bot"]["group_names"] = {123456: "测试群"}
    profile = load_bot_profile(GlobalConfig.model_validate(config))
    assert profile.action_protocol == "native_tools"
    assert profile.group_names == {123456: "测试群"}


@pytest.mark.parametrize(
    "url",
    [
        "ws://localhost/",
        "https://localhost/",
        "wss://",
        "wss://localhost:invalid/",
        "wss://user:password@localhost/",
        "wss://localhost/?access_token=secret",
        "wss://localhost/#x",
    ],
)
def test_onebot_forward_url_requires_wss_without_embedded_credentials(url: str) -> None:
    with pytest.raises(ValueError, match="remote_url must be a WSS URL"):
        OneBotWSConfig(remote_url=url)


@pytest.mark.parametrize(
    "url",
    [
        "ftp://localhost/embeddings",
        "https:///embeddings",
        "https://localhost:invalid/embeddings",
        "https://user:password@localhost/embeddings",
        "https://localhost/embeddings?key=secret",
        "https://localhost/embeddings#fragment",
    ],
)
def test_embedding_url_requires_plain_http_endpoint(url: str) -> None:
    with pytest.raises(ValueError, match="base_url"):
        EmbeddingConfig(base_url=url)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::1]"])
def test_managed_service_accepts_loopback_health_url(host: str) -> None:
    config = ManagedLocalServiceConfig(
        enabled=True, command=["server"], health_url=f"http://{host}:8000/health"
    )
    assert config.idle_shutdown_seconds == 1800


@pytest.mark.parametrize(
    "url",
    [
        "",
        "https://localhost:8000/health",
        "http://127.0.0.2:8000/health",
        "http://localhost.test:8000/health",
        "http://user:secret@localhost:8000/health",
        "http://localhost:8000/health?",
        "http://localhost:8000/health#fragment",
        "http://localhost:0/health",
        "http://localhost:65536/health",
        "http://[::1]extra:8000/health",
    ],
)
def test_enabled_managed_service_requires_plain_loopback_health_url(url: str) -> None:
    with pytest.raises(ValueError, match="health_url must be a loopback HTTP URL"):
        ManagedLocalServiceConfig(enabled=True, command=["server"], health_url=url)


@pytest.mark.parametrize("command", [[], ["  "]])
def test_enabled_managed_service_requires_executable(command: list[str]) -> None:
    with pytest.raises(ValueError, match="requires a command"):
        ManagedLocalServiceConfig(enabled=True, command=command, health_url="http://localhost:80")


def test_global_config_loads_shared_account_and_yaml_anya(config_tree: Path) -> None:
    config = load_global_config(config_tree)
    profile = load_bot_profile(config)

    assert config.postgres.dsn == "postgresql://test:fake@127.0.0.1/kairos_test"
    assert (config.postgres.pool_min_size, config.postgres.pool_max_size) == (2, 10)
    assert config.onebot_ws.host == "127.0.0.1"
    assert config.onebot_ws.remote_url is None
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
    assert profile.coalesce.calm_quiet_seconds == 2.0
    assert profile.rate_limit.peer_bot_max_turns == 2
    assert profile.stale_check.reply_max_delta == 5
    assert profile.ring_buffer_size == 40
    assert profile.gate_model_key == profile.reaction_model_key == "gate"
    assert profile.worker_model_key is None
    assert profile.gate.model_dump(exclude={"decision_prompt"}) == {
        "enabled": True,
        "enable_gate_reactions": False,
        "recent_messages_limit": 12,
        "timeout_seconds": 6.0,
        "first_text_timeout_seconds": 10.0,
        "response_headers_retries": 2,
        "fail_open": False,
        "pass_reason_to_main": True,
    }
    assert profile.reaction_cooldown.model_dump() == {
        "window_seconds": 300.0,
        "max_per_window": 2,
        "min_human_messages_between": 3,
        "same_emoji_cooldown_seconds": 600.0,
        "max_per_turn": 1,
    }
    assert profile.subagents.draw.autonomous_cooldown_seconds == 3600.0
    assert profile.compaction.model_dump() == {
        "enabled": False,
        "input_token_budget": 65536,
        "trigger_tokens": 49152,
        "target_summary_tokens": 16384,
        "max_retries": 3,
        "keep_recent_messages": 16,
        "max_persisted_summaries": 3,
        "epoch_soft_messages": 30,
        "epoch_trigger_messages": 65,
    }
    assert profile.memory.model_dump() == {
        "isolation_mode": "strict_group",
        "enabled": False,
        "warm_trigger_messages": 0,
        "max_notes_recalled": 5,
        "max_impressions_recalled": 10,
        "note_extract_interval_messages": 12,
        "idle_extract_seconds": 1800.0,
        "idle_extract_min_messages": 6,
        "m1_max_items": 80,
        "m1_max_staged_items": 500,
        "m1_max_notes": 3,
        "note_max_chars": 80,
        "snapshot_enabled": True,
        "m1_note_ttl_hours": 4.0,
        "memory_snapshot_max_tokens": 2400,
        "normal_budget": 10.0,
        "deep_budget": 30.0,
        "on_demand_recall_enabled": True,
        "on_demand_timeout_seconds": 2.0,
        "deep_recall_mode": "action",
        "embedding": EmbeddingConfig(provider="zhipu").model_dump(),
        "associative_auto_enabled": False,
        "associative_hint_max_chars": 256,
        "attribution_poll_seconds": 5.0,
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
        "whitelist_limit": 16,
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


def test_compatible_model_slot_can_be_assigned_to_multiple_stages(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["llm_models"]["chat_model"] = {
        "base_url": "https://proxy.invalid/v1",
        "api_key": "fixture-key",
        "model": "chat",
    }
    behavior = settings["bot"]["anya"]
    stages = ("l1b", "l1c", "l2", "l4a", "l4b", "l4c", "l4d", "activity")
    for stage in stages:
        behavior[stage]["model"] = "chat_model"
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    config = load_global_config(config_tree)
    profile = load_bot_profile(config)
    model = config.llm_models[profile.chat_model_key]
    assert profile.llm["chat_model"] == model
    assert model.request_format == "openai_chat_completions"
    assert model.request_temperature == 0.8
    assert profile.gate.enabled
    assert profile.model_slots() == dict.fromkeys(stages, "chat_model")
    assert not (profile.compaction.enabled or profile.memory.enabled)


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


@pytest.mark.parametrize("stage", ("l1b", "l1c", "l2", "l4a", "l4b", "l4c", "l4d", "activity"))
def test_unknown_model_slot(config_tree: Path, stage: str) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"][stage]["model"] = "unknown_model"
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(
        ValueError,
        match=rf"bot\.anya\.{stage}\.model references missing llm_models slot 'unknown_model'",
    ):
        load_bot_profile(load_global_config(config_tree))


@pytest.mark.parametrize("runner", ["web", "draw"])
def test_subagent_model_slot_is_validated_when_enabled(config_tree: Path, runner: str) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    agents = settings["bot"]["anya"]["subagents"]
    agents["enabled"] = True
    agents[runner].update(enabled=True, model="unknown_model")
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ValueError, match=rf"subagents\.{runner}\.model references missing"):
        load_bot_profile(load_global_config(config_tree))
    agents[runner]["enabled"] = False
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    assert (
        f"subagents_{runner}" not in load_bot_profile(load_global_config(config_tree)).model_slots()
    )


def test_legacy_default_draw_server_model_loads_without_llm_slot(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    agents = settings["bot"]["anya"]["subagents"]
    agents["enabled"] = True
    agents["draw"].update(enabled=True, model="sd-cpp-local")
    del agents["draw"]["server_model"]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    profile = load_bot_profile(load_global_config(config_tree))
    assert profile.subagents.draw.server_model == "sd-cpp-local"
    assert profile.subagents.draw.model == "" and "subagents_draw" not in profile.model_slots()


@pytest.mark.parametrize("preset", ("anya", "strict"))
def test_preset_preserves_yaml_subsystem_settings(config_tree: Path, preset: str) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["preset"] = preset
    behavior = settings["bot"][preset]
    behavior["l1b"].update(enabled=False, reminder="聊做饭就接话", first_text_timeout_seconds=12)
    behavior["l1c"].update(reminder="选友好的表情", timeout_seconds=2.5)
    behavior["l2"].update(reminder="只回答做法", enabled_tools=["current_time"])
    for section in ("schedule", "m1", "activity", "image_gen"):
        behavior[section]["enabled"] = True
    behavior["image_gen"].update(base_url="https://images.invalid/v1", model="image-test")
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    profile = load_bot_profile(load_global_config(config_tree))
    assert not profile.gate.enabled
    assert profile.gate_model_key == profile.reaction_model_key == "gate"
    assert profile.gate.decision_prompt == "聊做饭就接话"
    assert profile.gate.first_text_timeout_seconds == 12
    assert profile.reaction_timeout_seconds == 2.5
    assert profile.system_reminders.model_dump() == {"l1c": "选友好的表情", "l2": "只回答做法"}
    assert profile.schedule.enabled and profile.memory.enabled
    assert profile.activity.enabled and profile.image_gen.enabled
    assert profile.enabled_tools == ["current_time"]


@pytest.mark.parametrize("omitted", (True, False), ids=("omitted", "empty"))
def test_absent_text_and_optional_model_slots_stay_empty(config_tree: Path, omitted: bool) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = settings["bot"]["anya"]
    behavior["l1b"]["enabled"] = False
    fields = {
        "": ("nickname", "persona_prompt"),
        "l1a": ("poke_reply",),
        "l1b": ("model", "reminder", "system_rules"),
        "l1c": ("model", "reminder", "system_rules"),
        "l2": ("reminder", "system_rules"),
        "l4a": ("model", "system_rules"),
        "l4b": ("model", "system_rules"),
        "l4c": ("model", "system_rules"),
        "l4d": ("model", "system_rules"),
        "activity": ("model",),
    }
    for stage, keys in fields.items():
        target = behavior[stage] if stage else behavior
        for field in keys:
            if omitted:
                target.pop(field)
            else:
                target[field] = ""
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    profile = load_bot_profile(load_global_config(config_tree))
    assert profile.nickname == profile.persona_prompt == profile.poke_reply == ""
    assert not any(profile.system_rules.model_dump().values())
    assert profile.gate.decision_prompt == ""
    assert profile.system_reminders.model_dump() == {"l1c": "", "l2": ""}
    assert {stage: slot for stage, slot in profile.model_slots().items() if slot} == {"l2": "chat"}


@pytest.mark.parametrize("model", (None, ""))
def test_enabled_gate_requires_a_model_slot(config_tree: Path, model: str | None) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    gate = settings["bot"]["anya"]["l1b"]
    if model is None:
        del gate["model"]
    else:
        gate["model"] = model
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match="enabled L1-b requires an explicit model slot"):
        load_global_config(config_tree)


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
    ("path", "value"),
    (
        ("l0.calm_max_batch", 0),
        ("l0.burst_quiet_seconds", -1),
        ("l0.rpm_hard_ratio", 1.1),
        ("l1a.peer_bot_max_turns", -1),
        ("l1b.timeout_seconds", 0),
        ("l1b.first_text_timeout_seconds", 0),
        ("l1b.response_headers_retries", -1),
        ("l1c.recent_messages_limit", 0),
        ("l1c.catalog.inject_limit", 0),
        ("l1c.catalog.refresh_interval_hours", 0),
        ("l1c.catalog.fail_cooldown_days", 0),
        ("l2.max_reply_bubbles", 0),
        ("l2.repeat_similarity_threshold", 1.1),
        ("l3.reply_max_delta", -1),
        ("l4a.input_token_budget", 0),
        ("l4a.trigger_tokens", 0),
        ("l4a.target_summary_tokens", 0),
        ("l4a.max_retries", 0),
        ("l4a.keep_recent_messages", 0),
        ("l4a.max_persisted_summaries", 0),
        ("l4a.epoch_soft_messages", 0),
        ("l4a.note_extract_interval_messages", 0),
        ("l4a.idle_extract_seconds", -1),
        ("l4a.idle_extract_min_messages", 0),
        ("l4b.poll_seconds", 0),
        ("l4c.hint_max_chars", 0),
        ("l4d.hour_local", 24),
        ("l4d.mode", "on"),
        ("m0.ring_buffer_size", 0),
        ("m1.max_items", 0),
        ("m1.max_notes", -1),
        ("m1.note_max_chars", 0),
        ("m1.snapshot_max_tokens", 0),
        ("m2.warm_trigger_messages", -1),
        ("m2.on_demand_timeout_seconds", 0),
        ("m2.deep_recall_mode", "invalid"),
        ("m2.embedding.dimensions", 0),
        ("m2.embedding.batch_size", 65),
        ("m2.max_notes_recalled", -1),
        ("m2.max_impressions_recalled", -1),
    ),
)
def test_config_rejects_invalid_ranges(config_tree: Path, path: str, value: str | float) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    target = settings["bot"]["anya"]
    *sections, field = path.split(".")
    for section in sections:
        target = target[section]
    target[field] = value
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"bot\.anya\.{re.escape(path)}"):
        load_global_config(config_tree)


@pytest.mark.parametrize(
    ("section", "field"),
    (
        ("l0", "fast_max_seconds"),
        ("l1b", "first_text_timeout_seconds"),
        ("l3", "reply_max_delta"),
        ("m0", "ring_buffer_size"),
        ("m1", "note_max_chars"),
    ),
)
def test_numeric_stage_settings_must_be_present(
    config_tree: Path, section: str, field: str
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    del settings["bot"]["anya"][section][field]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"bot\.anya\.{section}\.{field}"):
        load_global_config(config_tree)


@pytest.mark.parametrize(
    ("section", "field", "value"),
    (
        ("", "gate", {}),
        ("", "coalesce", {}),
        ("", "compaction", {}),
        ("", "memory", {}),
        ("", "rate_limit", {}),
        ("", "stale_check", {}),
        ("", "debounce", {}),
        ("", "system_reminders", {}),
        ("", "system_rules", "原共享规则"),
        ("", "instruction_reminder", "旧提示"),
        ("", "chat_model_key", "chat"),
        ("", "gate_model_key", "gate"),
        ("", "reaction_model_key", "gate"),
        ("", "worker_model_key", "chat"),
        ("l1b", "persona_card", "额外人设"),
        ("l1b", "decision_prompt", "重复提示"),
        ("l4a", "trigger_ratio", 0.75),
        ("l4a", "summary_max_tokens", 300),
    ),
)
def test_legacy_fields_are_rejected(
    config_tree: Path, section: str, field: str, value: object
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = settings["bot"]["anya"]
    target = behavior[section] if section else behavior
    target[field] = value
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    path = "bot.anya." + (f"{section}." if section else "") + field
    with pytest.raises(ValueError, match=re.escape(path)):
        load_global_config(config_tree)


@pytest.mark.parametrize(
    ("section", "invalid", "message"),
    (
        ("l0", {"calm_rate_max": 25}, "calm_rate_max must be less"),
        ("l0", {"rpm_soft_ratio": 0.95}, "rpm_soft_ratio must be less"),
        ("l0", {"fast_quiet_seconds": 2.0}, "fast_quiet_seconds must be less"),
        ("l3", {"direct_max_delta": 6}, "direct_max_delta must be less"),
        ("l4a", {"epoch_trigger_messages": 30}, "epoch_soft_messages must be less"),
        ("l4a", {"target_summary_tokens": 49152}, "target_summary_tokens must be less"),
        ("m1", {"max_items": 2}, "max_notes must be less"),
        ("m1", {"max_staged_items": 0}, "max_staged_items"),
        ("m1", {"max_items": None, "max_notes": 81}, "max_notes must be less"),
        ("m2", {"normal_budget": 31}, "normal_budget must be less"),
    ),
)
def test_config_rejects_inconsistent_limits(
    config_tree: Path, section: str, invalid: dict, message: str
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["anya"][section].update(invalid)
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=message):
        load_global_config(config_tree)


def test_stage_limits_follow_yaml_instead_of_old_caps(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = settings["bot"]["anya"]
    behavior["l1c"]["catalog"]["inject_limit"] = 35
    behavior["l2"]["max_reply_bubbles"] = 7
    behavior["l4a"]["max_retries"] = 8
    behavior["l4a"].update(idle_extract_seconds=0, idle_extract_min_messages=12)
    behavior["l4c"]["timeout_seconds"] = 15.0
    behavior["m1"].update(
        max_items=28, max_staged_items=700, max_notes=8, note_max_chars=80, snapshot_max_tokens=1200
    )
    behavior["m2"].update(
        on_demand_recall_enabled=False, on_demand_timeout_seconds=0.75, deep_recall_mode="tool"
    )
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    profile = load_bot_profile(load_global_config(config_tree))
    assert profile.emoji_catalog.inject_limit == 35
    assert profile.reply_max_bubbles == 7
    assert profile.compaction.max_retries == 8
    assert profile.memory.associative_timeout_seconds == 15.0
    assert profile.memory.m1_max_items == 28
    assert profile.memory.m1_max_staged_items == 700
    assert profile.memory.m1_max_notes == 8
    assert profile.memory.note_max_chars == 80
    assert profile.memory.memory_snapshot_max_tokens == 1200
    assert profile.memory.idle_extract_seconds == 0
    assert profile.memory.idle_extract_min_messages == 12
    assert not profile.memory.on_demand_recall_enabled
    assert profile.memory.on_demand_timeout_seconds == 0.75
    assert profile.memory.deep_recall_mode == "tool"


def test_optional_memory_settings_resolve_from_legacy_yaml(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = settings["bot"]["anya"]
    behavior["m0"]["ring_buffer_size"] = 9
    del behavior["m1"]["max_items"]
    behavior["m1"]["max_notes"] = 18
    for field in (
        "warm_trigger_messages",
        "on_demand_recall_enabled",
        "on_demand_timeout_seconds",
        "deep_recall_mode",
        "embedding",
    ):
        del behavior["m2"][field]
    del behavior["m2"]["isolation_mode"]
    del behavior["workspace"]["media"]
    del behavior["l4a"]["idle_extract_seconds"]
    del behavior["l4a"]["idle_extract_min_messages"]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    profile = load_bot_profile(load_global_config(config_tree))
    memory = profile.memory
    assert memory.isolation_mode == "strict_group"
    assert profile.workspace.media.model_dump() == {
        "recall_limit": 4,
        "sticker_collect_enabled": False,
        "sticker_review_model": "",
        "sticker_collect_cooldown_seconds": 60.0,
        "web_find_ttl_hours": 336,
    }
    assert memory.m1_max_items == memory.m1_max_notes == 18
    assert memory.warm_trigger_messages == 0
    assert memory.on_demand_recall_enabled
    assert memory.on_demand_timeout_seconds == 2.0
    assert memory.deep_recall_mode == "action"
    assert memory.embedding == EmbeddingConfig()
    assert memory.idle_extract_seconds == 1800.0
    assert memory.idle_extract_min_messages == 6


def test_switches_preset_on_same_account_without_inheriting_persona(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    bot = settings["bot"]
    bot["allowed_groups"] = [10000000000000002]
    bot["anya"]["persona_prompt"] = "Anya 自定义人设"
    bot["strict"]["persona_prompt"] = "Strict 自定义人设"
    bot["anya"]["l1b"]["system_rules"] = "群聊门控规则"
    bot["anya"]["l2"]["system_rules"] = "群聊回复规则"
    bot["strict"]["l2"]["system_rules"] = "验收回复规则"
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    companion = load_bot_profile(load_global_config(config_tree))

    bot["preset"] = "strict"
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    strict = load_bot_profile(load_global_config(config_tree))
    assert companion.preset == "anya" and companion.persona_prompt == "Anya 自定义人设"
    assert strict.self_id == companion.self_id
    assert strict.allowed_groups == companion.allowed_groups == [10000000000000002]
    assert strict.llm == companion.llm
    assert strict.preset == "strict" and strict.bot_id == "2"
    assert strict.prompt_style == "strict" and strict.profile_type == "utility_assistant"
    assert strict.persona_prompt == "Strict 自定义人设"
    assert companion.system_rules.l1b == "群聊门控规则"
    assert (companion.system_rules.l2, strict.system_rules.l2) == ("群聊回复规则", "验收回复规则")
    assert strict.system_reminders.l2 != companion.system_reminders.l2


def test_missing_selected_preset_does_not_use_another_preset(config_tree: Path) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    settings["bot"]["preset"] = "strict"
    del settings["bot"]["strict"]
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")

    with pytest.raises(ValueError, match=r"bot\.strict is missing"):
        load_bot_profile(load_global_config(config_tree))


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


def test_yaml_disables_optional_stages_and_image_key_is_private(
    config_tree: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = yaml.safe_load(config_tree.read_text(encoding="utf-8"))
    behavior = settings["bot"]["anya"]
    profile = load_bot_profile(load_global_config(config_tree))
    assert not any(
        block.enabled
        for block in (profile.schedule, profile.workspace, profile.activity, profile.image_gen)
    )
    assert profile.schedule.sleep_hours == (1, 8)
    assert profile.activity.quiet_window_minutes == (15, 45)
    monkeypatch.setenv("KAIROS_TEST_IMAGE_KEY", "private-image-key")
    behavior["image_gen"]["api_key"] = "${KAIROS_TEST_IMAGE_KEY}"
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
    settings["bot"]["anya"][section][field] = value
    config_tree.write_text(yaml.safe_dump(settings), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        load_global_config(config_tree)
