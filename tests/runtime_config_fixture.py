"""Explicit Bot settings for tests, derived from the shipped YAML example."""

from copy import deepcopy
from functools import cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

from kairos.config import GlobalConfig, load_bot_profile


def preset_settings(preset: str = "anya") -> dict[str, Any]:
    example = Path(__file__).resolve().parents[1] / "config" / "global.example.yaml"
    return deepcopy(yaml.safe_load(example.read_text(encoding="utf-8"))["bot"][preset])


@cache
def _settings_by_model() -> dict[str, dict[str, Any]]:
    settings = preset_settings()
    settings["l1b"]["enabled"] = False
    settings["l1b"]["model"] = ""
    settings["l1c"]["model"] = ""
    settings["l2"]["model"] = "chat"
    settings["l2"]["reminder"] = ""
    # Keep scratchpad eviction fixtures small as the shipped snapshot budget grows.
    settings["m1"]["snapshot_max_tokens"] = 600
    for stage in ("l4a", "l4b", "l4c", "l4d", "activity"):
        settings[stage]["model"] = ""
    config = GlobalConfig.model_validate(
        {
            "postgres": {"dsn": "postgresql://fixture"},
            "llm_models": {"chat": {"provider": "openai", "model": "test", "api_key": "test"}},
            "bot": {"preset": "anya", "self_id": 1, "anya": settings},
        }
    )
    profile = load_bot_profile(config).model_copy(update={"llm": {}, "trigger_mode": None})
    nested = {
        type(value).__name__: value.model_dump(mode="json")
        for _, value in profile
        if isinstance(value, BaseModel)
    }
    nested["ImageGenConfig"]["api_key"] = ""
    nested["BotProfile"] = profile.model_dump(mode="json")
    nested["BotProfile"]["image_gen"]["api_key"] = ""
    return nested


def runtime_config[Config: BaseModel](model: type[Config], /, **values: Any) -> Config:
    fields = deepcopy(_settings_by_model()[model.__name__])
    for name, value in values.items():
        if isinstance(value, dict) and isinstance(fields.get(name), dict):
            fields[name].update(value)
        else:
            fields[name] = value
    return model.model_validate(fields)
