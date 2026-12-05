from copy import deepcopy
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import yaml


class FakeStore:
    def __init__(self) -> None:
        self.save_message = AsyncMock(return_value=None)
        self.load_recent_messages = AsyncMock(return_value=[])
        self.save_audit_log = AsyncMock(return_value=None)
        self.health_check = AsyncMock(return_value=True)
        self.save_summary = AsyncMock(return_value=None)
        self.load_recent_summaries = AsyncMock(return_value=[])
        self.upsert_user_impression = AsyncMock(return_value=None)
        self.load_user_impressions = AsyncMock(return_value=[])
        self.save_memory_note = AsyncMock(return_value=None)
        self.recall_memory_notes = AsyncMock(return_value=[])


class FakeSender:
    def __init__(self) -> None:
        self.send_group_msg = AsyncMock(return_value=None)
        self.set_msg_emoji_like = AsyncMock(return_value=None)


@pytest.fixture
def config_tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Write an isolated configuration with test credentials."""
    global_path = tmp_path / "global.yaml"
    template = Path(__file__).resolve().parents[1] / "config" / "global.example.yaml"
    config = yaml.safe_load(template.read_text(encoding="utf-8"))
    bot = config["bot"]
    bot["allowed_groups"] = []
    chat = config["llm_models"]["chat"]
    chat["thinking_level"] = "minimal"
    config["llm_models"]["gate"] = {**chat, "temperature": 0.1, "max_tokens": 160, "max_retries": 0}
    for preset in ("anya", "strict"):
        # Separate the YAML aliases so changing one preset in a test leaves the other alone.
        bot[preset] = deepcopy(bot[preset])
        bot[preset]["l1b"]["model"] = "gate"
        bot[preset]["l1c"]["model"] = "gate"
    global_path.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )

    monkeypatch.setenv("KAIROS_PG_DSN", "postgresql://test:fake@127.0.0.1/kairos_test")
    monkeypatch.setenv("KAIROS_ONEBOT_ACCESS_TOKEN", "test-ws-token")
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    return global_path
