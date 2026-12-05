from hashlib import sha256
from pathlib import Path
from textwrap import indent

import pytest
import yaml
from runtime_config_fixture import preset_settings

from kairos.admin.config_editor import ConfigConflict, YamlConfigFile
from kairos.config import ConfigSyntaxError, load_bot_profile, load_global_config


def _test_yaml() -> str:
    anya = preset_settings()
    del anya["persona_prompt"]
    del anya["subagents"]
    strict = preset_settings("strict")
    del strict["subagents"]
    strict["l2"]["reminder"] = "核对格式"
    return (
        """# configuration heading
postgres:
  dsn: postgresql://unused
llm_models:
  chat:
    provider: openai
    model: old-model # model comment
    api_key: "${KAIROS_TEST_ADMIN_KEY}" # keep placeholder
bot:
  preset: anya
  self_id: 10000001
  allowed_groups: [10002]
  anya:
    persona_prompt: | # persona comment
      大家好
      我是安雅
"""
        + indent(yaml.safe_dump(anya, allow_unicode=True, sort_keys=False), "    ")
        + "  strict:\n"
        + indent(yaml.safe_dump(strict, allow_unicode=True, sort_keys=False), "    ")
        + "# end of file\n"
    )


_YAML = _test_yaml()


@pytest.fixture
def editor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[YamlConfigFile, Path]:
    path = tmp_path / "config.yaml"
    monkeypatch.setenv("KAIROS_TEST_ADMIN_KEY", "expanded-test-key")
    path.write_text(_YAML, encoding="utf-8")
    path.chmod(0o640)
    return YamlConfigFile(path), path


def test_save_keeps_exact_yaml_and_file_permissions(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    source, revision = tool.read()
    assert (source, revision) == (_YAML, sha256(_YAML.encode()).hexdigest())

    updated = source.replace("old-model", "updated-model").replace("preset: anya", "preset: strict")
    new_revision = tool.save(updated, revision)
    assert tool.read() == (updated, new_revision)
    assert new_revision == sha256(updated.encode()).hexdigest()
    assert path.read_bytes() == updated.encode()
    assert path.stat().st_mode & 0o777 == 0o640
    assert list(path.parent.iterdir()) == [path]

    profile = load_bot_profile(load_global_config(path))
    assert profile.prompt_style == "strict" and profile.system_reminders.l2 == "核对格式"
    assert profile.llm["chat"].model == "updated-model"
    assert profile.llm["chat"].api_key == "expanded-test-key"
    assert "expanded-test-key" not in updated


def test_same_source_is_a_noop(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    source, revision = tool.read()
    original = path.stat()

    assert tool.save(source, revision) == revision
    current = path.stat()
    assert (current.st_ino, current.st_mtime_ns) == (original.st_ino, original.st_mtime_ns)


def test_stale_revision_preserves_the_external_edit(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    source, revision = tool.read()
    external = source.replace("old-model", "external-model")
    path.write_text(external, encoding="utf-8")

    with pytest.raises(ConfigConflict):
        tool.save(source.replace("old-model", "editor-model"), revision)
    assert path.read_bytes() == external.encode()
    assert list(path.parent.iterdir()) == [path]


def test_syntax_diagnostic_includes_source_location(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    _, revision = tool.read()
    with pytest.raises(ConfigSyntaxError) as error:
        tool.save("postgres: {dsn: broken\nbot: [", revision)
    assert error.value.line is not None and error.value.line > 0
    assert error.value.column is not None and error.value.column > 0
    assert path.read_text(encoding="utf-8") == _YAML


@pytest.mark.parametrize(
    "invalid",
    [
        _YAML.replace("preset: anya", "preset: missing"),
        _YAML.replace("    l2:\n      model: chat", "    l2:\n      model: missing", 1),
        _YAML.replace("provider: openai", "provider: unsupported"),
        _YAML.replace("KAIROS_TEST_ADMIN_KEY", "KAIROS_TEST_UNSET_EDITOR_KEY"),
        _YAML + "logging: {level: INOF}\n",
        _YAML + "admin_ui: {enabled: true, host: localhost}\n",
        _YAML.replace(
            "    persona_prompt:", "    reply_split: {enabled: false}\n    persona_prompt:"
        ),
        _YAML + "recursive: &repeat [*repeat]\n",
        "#" * (256 * 1024 + 1),
    ],
    ids=[
        "unknown-preset",
        "missing-active-model",
        "unknown-provider",
        "missing-environment-variable",
        "unknown-logging-level",
        "invalid-admin-host",
        "removed-split-settings",
        "recursive-alias",
        "oversized-yaml",
    ],
)
def test_invalid_yaml_leaves_original_file_untouched(
    editor: tuple[YamlConfigFile, Path], invalid: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    tool, path = editor
    monkeypatch.delenv("KAIROS_TEST_UNSET_EDITOR_KEY", raising=False)
    before = path.read_bytes()
    _, revision = tool.read()

    with pytest.raises(ValueError) as error:
        tool.save(invalid, revision)
    assert "expanded-test-key" not in str(error.value)
    assert path.read_bytes() == before
    assert list(path.parent.iterdir()) == [path]


def test_rejects_symlink_to_another_file(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    source, revision = tool.read()
    link = path.parent / "other.yaml"
    link.symlink_to(path)
    linked = YamlConfigFile(link)

    with pytest.raises(OSError):
        linked.read()
    with pytest.raises(OSError):
        linked.save(source.replace("old-model", "updated-model"), revision)
    assert link.is_symlink()
    assert tool.read() == (source, revision)


def test_save_validates_and_reloads_stage_fields(editor: tuple[YamlConfigFile, Path]) -> None:
    tool, path = editor
    source, revision = tool.read()
    updated = (
        source.replace("pass_reason_to_main: true", "pass_reason_to_main: false", 1)
        .replace("active_rate_max: 25", "active_rate_max: 30", 1)
        .replace(
            "qface_index_path: data/emoji/qface_index_v2.json",
            "qface_index_path: tmp-qface.json",
            1,
        )
        .replace("hour_local: 4", "hour_local: 5", 1)
    )
    revision = tool.save(updated, revision)
    profile = load_bot_profile(load_global_config(path))
    assert not profile.gate.pass_reason_to_main
    assert profile.coalesce.active_rate_max == 30
    assert profile.emoji_catalog.qface_index_path == "tmp-qface.json"
    assert profile.memory.dreaming_hour_local == 5
    with pytest.raises(ValueError, match=r"l4d\.hour_local"):
        tool.save(updated.replace("hour_local: 5", "hour_local: 25", 1), revision)
    assert tool.read() == (updated, revision)


def test_admin_yaml_masks_literal_web_key_and_preserves_it_on_save(editor) -> None:
    tool, path = editor
    original = _YAML.replace(
        "  strict:\n",
        '    subagents: &agents {web: {api_key: &web_key "test-literal-web-key"}}\n  strict:\n',
    ).replace("# end of file", "    subagents: *agents\n# end of file")
    path.write_text(original)
    source, revision, error = tool.read_for_admin()
    assert error is None
    assert "test-literal-web-key" not in source
    assert '&web_key "[stored web API key 0]"' in source
    updated = source.replace("old-model", "new-model")
    tool.save(updated, revision)
    assert path.read_text() == original.replace("old-model", "new-model")
    assert (
        load_bot_profile(load_global_config(path)).subagents.web.api_key == "test-literal-web-key"
    )
