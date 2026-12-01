from pathlib import Path
from shutil import copyfile

import pytest
import yaml

from kairos.config import CompactionConfig, load_bot_profiles, load_global_config


def test_example_configs_load(config_tree: tuple[Path, Path]) -> None:
    global_path, bots_dir = config_tree
    config = load_global_config(global_path)
    (profile,) = load_bot_profiles(bots_dir)

    assert config.postgres.dsn == "postgresql://test:fake@127.0.0.1/kairos_test"
    assert (config.postgres.pool_min_size, config.postgres.pool_max_size) == (2, 10)
    assert config.onebot_ws.host == "127.0.0.1"
    assert config.onebot_ws.send_timeout_seconds == 10.0
    assert config.onebot_ws.access_token == "test-ws-token"
    assert config.logging.level == "INFO"
    assert not config.llm_models
    assert not config.admin_ui.enabled
    assert (config.admin_ui.host, config.admin_ui.port) == ("127.0.0.1", 8081)
    assert (config.admin_ui.log_buffer_size, config.admin_ui.trace_buffer_size) == (500, 100)
    assert profile.prompt_style == "companion"
    assert profile.instruction_reminder == ""
    assert profile.enabled_tools == []
    model = profile.llm[profile.chat_model_key]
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
    assert profile.gate_model_key is profile.worker_model_key is None
    assert profile.gate.model_dump() == {
        "enabled": False,
        "persona_card": "",
        "recent_messages_limit": 12,
        "timeout_seconds": 1.5,
        "fail_open": False,
        "energy_max": 100.0,
        "energy_recover_per_min": 5.0,
        "energy_cost_reply": 25.0,
        "energy_cost_react": 5.0,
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
    }
    assert profile.memory.model_dump() == {
        "enabled": False,
        "warm_trigger_messages": 6,
        "max_notes_recalled": 5,
        "max_impressions_recalled": 10,
        "note_extract_interval_messages": 12,
    }


def test_env_expansion_preserves_literal_values(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    global_path, bots_dir = config_tree
    secret = "abc: # value with YAML punctuation"
    monkeypatch.setenv("GEMINI_API_KEY", secret)
    monkeypatch.setenv("TEST_GROUP_ID", "10000000000000002")
    profile_path = bots_dir / "1.yaml"
    profile_text = profile_path.read_text(encoding="utf-8")
    profile_path.write_text(
        profile_text.replace("${GEMINI_API_KEY}", "prefix/${GEMINI_API_KEY}/suffix").replace(
            "allowed_groups: []", 'allowed_groups: ["${TEST_GROUP_ID}"]'
        ),
        encoding="utf-8",
    )

    config = load_global_config(global_path)
    (profile,) = load_bot_profiles(bots_dir, config)
    assert profile.llm["chat"].api_key == f"prefix/{secret}/suffix"
    assert secret not in repr(profile)
    assert profile.allowed_groups == [10000000000000002]


def test_missing_environment_variable(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, bots_dir = config_tree
    monkeypatch.delenv("GEMINI_API_KEY")

    with pytest.raises(ValueError, match=r"1\.yaml: missing environment variable GEMINI_API_KEY"):
        load_bot_profiles(bots_dir)


def test_legacy_global_model_remains_loadable(config_tree: tuple[Path, Path]) -> None:
    global_path, bots_dir = config_tree
    settings = yaml.safe_load(global_path.read_text(encoding="utf-8"))
    settings["llm_models"] = {
        "chat_model": {
            "base_url": "https://proxy.invalid/v1",
            "api_key": "legacy-key",
            "model": "chat",
        }
    }
    global_path.write_text(yaml.safe_dump(settings), encoding="utf-8")
    profile_path = bots_dir / "1.yaml"
    profile = yaml.safe_load(profile_path.read_text(encoding="utf-8"))
    del profile["llm"]
    profile["chat_model_key"] = "chat_model"
    profile_path.write_text(yaml.safe_dump(profile), encoding="utf-8")

    config = load_global_config(global_path)
    (loaded,) = load_bot_profiles(bots_dir, config)
    model = config.llm_models[loaded.chat_model_key]
    assert not loaded.llm
    assert model.request_format == "openai_chat_completions"
    assert model.request_temperature == 0.8
    assert not (loaded.gate.enabled or loaded.compaction.enabled or loaded.memory.enabled)

    profile.update(
        gate={"enabled": True}, gate_model_key="chat_model", worker_model_key="chat_model"
    )
    profile_path.write_text(yaml.safe_dump(profile), encoding="utf-8")
    (loaded,) = load_bot_profiles(bots_dir, config)
    assert loaded.gate.enabled
    assert loaded.gate_model_key == loaded.worker_model_key == "chat_model"


def test_invalid_bot_ids_name_their_env_variables(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, bots_dir = config_tree
    monkeypatch.setenv("TEST_ACCOUNT_ID", "replace-account-id")
    monkeypatch.setenv("TEST_GROUP_ID", "replace-group-id")
    profile_path = bots_dir / "1.yaml"
    profile = yaml.safe_load(profile_path.read_text(encoding="utf-8"))
    profile.update(self_id="${TEST_ACCOUNT_ID}", allowed_groups=["${TEST_GROUP_ID}"])
    profile_path.write_text(yaml.safe_dump(profile), encoding="utf-8")

    with pytest.raises(ValueError, match=r"Check TEST_ACCOUNT_ID, TEST_GROUP_ID in \.env"):
        load_bot_profiles(bots_dir)


def test_only_selected_numeric_files_are_loaded(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, bots_dir = config_tree
    profile = yaml.safe_load((bots_dir / "1.yaml").read_text(encoding="utf-8"))
    profile.update(self_id=10000000000000003, nickname="陈阿呆")
    (bots_dir / "3.yaml").write_text(yaml.safe_dump(profile), encoding="utf-8")
    (bots_dir / "2.yaml").write_text("self_id: ${UNDEFINED_DISABLED_BOT}", encoding="utf-8")
    monkeypatch.setenv("KAIROS_ENABLED_BOTS", "3, 1")

    profiles = load_bot_profiles(bots_dir)

    assert [(item.bot_id, item.nickname, item.self_id) for item in profiles] == [
        ("3", "陈阿呆", 10000000000000003),
        ("1", "林小满", 10000000000000001),
    ]


@pytest.mark.parametrize(
    ("selection", "message"),
    (
        ("", "Set KAIROS_ENABLED_BOTS"),
        ("1,legacy_bot", "comma-separated list of numeric Bot IDs"),
        ("1,,2", "comma-separated list of numeric Bot IDs"),
        ("1,1", "duplicate Bot ID"),
        ("2", r"2\.yaml: missing profile selected by KAIROS_ENABLED_BOTS"),
    ),
)
def test_invalid_bot_selection(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch, selection: str, message: str
) -> None:
    _, bots_dir = config_tree
    monkeypatch.setenv("KAIROS_ENABLED_BOTS", selection)
    with pytest.raises(ValueError, match=message):
        load_bot_profiles(bots_dir)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    (("bot_id", 1, "bot_id must match"), ("self_id", 10000000000000001, "duplicate self_id")),
)
def test_invalid_profile_identity(
    config_tree: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    field: str,
    value: int,
    message: str,
) -> None:
    global_path, bots_dir = config_tree
    second_profile = {
        "self_id": 10000000000000002,
        "nickname": "测试群友",
        "persona_prompt": "我是一位测试群友。",
        "chat_model_key": "chat_model",
        field: value,
    }
    (bots_dir / "2.yaml").write_text(yaml.safe_dump(second_profile), encoding="utf-8")
    monkeypatch.setenv("KAIROS_ENABLED_BOTS", "1,2")

    with pytest.raises(ValueError, match=message):
        load_bot_profiles(bots_dir, load_global_config(global_path))


def test_unknown_chat_model_key(config_tree: tuple[Path, Path]) -> None:
    global_path, bots_dir = config_tree
    profile_path = bots_dir / "1.yaml"
    profile_text = profile_path.read_text(encoding="utf-8")
    profile_path.write_text(profile_text + "\nchat_model_key: unknown_model\n", encoding="utf-8")

    with pytest.raises(ValueError, match="unknown chat_model_key 'unknown_model'"):
        load_bot_profiles(bots_dir, load_global_config(global_path))


@pytest.mark.parametrize("field", ("gate_model_key", "worker_model_key"))
def test_unknown_optional_model_key(config_tree: tuple[Path, Path], field: str) -> None:
    _, bots_dir = config_tree
    path = bots_dir / "1.yaml"
    path.write_text(
        path.read_text(encoding="utf-8") + f"\n{field}: unknown_model\n", encoding="utf-8"
    )

    with pytest.raises(ValueError, match=f"unknown {field} 'unknown_model'"):
        load_bot_profiles(bots_dir)


def test_enabled_gate_requires_local_model(config_tree: tuple[Path, Path]) -> None:
    _, bots_dir = config_tree
    path = bots_dir / "1.yaml"
    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    profile["gate"] = {"enabled": True, "persona_card": "爱聊烹饪"}
    path.write_text(yaml.safe_dump(profile), encoding="utf-8")

    with pytest.raises(ValueError, match=r"gate\.enabled requires gate_model_key"):
        load_bot_profiles(bots_dir)

    profile.update(gate_model_key="chat", worker_model_key="chat")
    path.write_text(yaml.safe_dump(profile), encoding="utf-8")
    (loaded,) = load_bot_profiles(bots_dir)
    assert loaded.gate.persona_card == "爱聊烹饪"


@pytest.mark.parametrize(
    ("section", "field", "value"),
    (
        ("gate", "persona_card", "a" * 201),
        ("gate", "recent_messages_limit", 0),
        ("gate", "timeout_seconds", 0),
        ("gate", "energy_max", 0),
        ("gate", "energy_recover_per_min", -1),
        ("gate", "energy_cost_reply", -1),
        ("gate", "energy_cost_react", -1),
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
        ("memory", "warm_trigger_messages", 0),
        ("memory", "max_notes_recalled", -1),
        ("memory", "max_impressions_recalled", -1),
        ("memory", "note_extract_interval_messages", 0),
    ),
)
def test_m2_config_rejects_invalid_ranges(
    config_tree: tuple[Path, Path], section: str, field: str, value: str | float
) -> None:
    _, bots_dir = config_tree
    path = bots_dir / "1.yaml"
    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    profile[section] = {field: value}
    path.write_text(yaml.safe_dump(profile), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"{section}\.{field}"):
        load_bot_profiles(bots_dir)


def test_strict_example_and_empty_sections(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    _, bots_dir = config_tree
    template = Path(__file__).resolve().parents[1] / "config/examples/bots/2_strict_tester.yaml"
    copyfile(template, bots_dir / "2.yaml")
    (companion,) = load_bot_profiles(bots_dir)
    monkeypatch.setenv("KAIROS_ENABLED_BOTS", "2")
    (strict,) = load_bot_profiles(bots_dir)
    assert strict.self_id == companion.self_id
    assert strict.bot_id == "2" and strict.prompt_style == "strict" and strict.instruction_reminder
    for section in ("gate", "compaction", "memory", "debounce", "rate_limit", "stale_check"):
        assert getattr(strict, section) == getattr(companion, section)


def test_legacy_compaction_fields_can_be_loaded() -> None:
    settings = CompactionConfig(input_token_budget=1024, trigger_ratio=0.5, summary_max_tokens=60)
    assert settings.input_token_budget == 1024 and settings.trigger_ratio == 0.5
    assert settings.summary_max_tokens == 60 and settings.max_retries == 3


def test_compaction_rejects_invalid_target() -> None:
    with pytest.raises(ValueError, match="target_summary_tokens must be less"):
        CompactionConfig(trigger_tokens=1024, target_summary_tokens=1024)


def test_admin_config_resolves_token_without_showing_it(
    config_tree: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    global_path, _ = config_tree
    monkeypatch.setenv("KAIROS_ADMIN_ACCESS_TOKEN", "test-private-token")
    payload = yaml.safe_load(global_path.read_text(encoding="utf-8"))
    payload["admin_ui"] = {
        "enabled": True,
        "port": 0,
        "access_token": "${KAIROS_ADMIN_ACCESS_TOKEN}",
    }
    global_path.write_text(yaml.safe_dump(payload), encoding="utf-8")
    admin = load_global_config(global_path).admin_ui
    assert admin.enabled and admin.port == 0
    assert admin.access_token == "test-private-token"
    assert "test-private-token" not in repr(admin)


def test_m3_blocks_default_to_disabled_and_image_key_is_private(
    config_tree: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    global_path, bots_dir = config_tree
    path = bots_dir / "1.yaml"
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw.update(schedule=None, workspace=None, activity=None, image_gen=None)
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    config = load_global_config(global_path)
    (profile,) = load_bot_profiles(bots_dir, config)
    assert not any(
        block.enabled
        for block in (profile.schedule, profile.workspace, profile.activity, profile.image_gen)
    )
    assert profile.schedule.sleep_hours == (1, 8)
    assert profile.activity.quiet_window_minutes == (15, 45)
    monkeypatch.setenv("KAIROS_TEST_IMAGE_KEY", "private-image-key")
    raw["image_gen"] = {"api_key": "${KAIROS_TEST_IMAGE_KEY}"}
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    (profile,) = load_bot_profiles(bots_dir, config)
    assert profile.image_gen.api_key == "private-image-key"
    assert "private-image-key" not in repr(profile)
    assert "api_key" not in profile.model_dump()["image_gen"]


@pytest.mark.parametrize(
    ("section", "field", "value", "error"),
    (
        ("schedule", "timezone", "Not/AZone", "schedule.timezone"),
        ("schedule", "sleep_hours", [24, 9], r"schedule.sleep_hours.0"),
        ("schedule", "browsing_interval_minutes", 0, "schedule.browsing_interval_minutes"),
        ("workspace", "max_files", 0, "workspace.max_files"),
        ("activity", "quiet_window_minutes", [45, 15], "ascending order"),
        ("activity", "min_interest_score", 11, "activity.min_interest_score"),
        ("activity", "rss_feeds", ["file:///tmp/rss"], "activity.rss_feeds"),
        ("image_gen", "timeout_seconds", 0, "image_gen.timeout_seconds"),
        ("image_gen", "base_url", "ftp://images.invalid", "image_gen.base_url"),
    ),
)
def test_m3_config_rejects_invalid_values(
    config_tree: tuple[Path, Path], section: str, field: str, value: object, error: str
) -> None:
    _, bots_dir = config_tree
    path = bots_dir / "1.yaml"
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    raw[section] = {field: value}
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ValueError, match=error):
        load_bot_profiles(bots_dir)
