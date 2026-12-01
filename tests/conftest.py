from pathlib import Path
from unittest.mock import AsyncMock

import pytest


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
    global_path.write_text(
        """\
postgres:
  dsn: "${KAIROS_PG_DSN}"
onebot_ws:
  access_token: "${KAIROS_ONEBOT_ACCESS_TOKEN}"
llm_models:
  chat:
    provider: google_ai_studio
    api_format: gemini_generate_content
    model: gemini-3.5-flash-lite
    api_key: "${GEMINI_API_KEY}"
    thinking_level: minimal
  gate:
    provider: google_ai_studio
    api_format: gemini_generate_content
    model: gemini-3.5-flash-lite
    api_key: "${GEMINI_API_KEY}"
    thinking_level: minimal
    temperature: 0.1
    max_tokens: 160
    max_retries: 0
bot:
  preset: anya
  self_id: 10000000000000001
  allowed_groups: []
  anya:
    trigger_names: [Anya, 安雅]
    gate_model_key: gate
    gate:
      decision_prompt: 话题感兴趣或需要回应时放行，适合简短反馈时贴表情，其余保持沉默。
""",
        encoding="utf-8",
    )

    monkeypatch.setenv("KAIROS_PG_DSN", "postgresql://test:fake@127.0.0.1/kairos_test")
    monkeypatch.setenv("KAIROS_ONEBOT_ACCESS_TOKEN", "test-ws-token")
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    return global_path
