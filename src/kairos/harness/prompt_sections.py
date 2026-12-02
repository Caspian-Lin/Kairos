"""Render configured prompts for model calls."""

import re
from html import escape

_SYSTEM_RULES_TAG = re.compile(r"</?system_rules>", re.IGNORECASE)


def system_rules_body(text: str) -> str:
    if not text.strip():
        return ""
    return _SYSTEM_RULES_TAG.sub(lambda match: escape(match[0], quote=False), text)


def format_system_rules(text: str) -> str:
    body = system_rules_body(text)
    return f"<system_rules>\n{body}\n</system_rules>" if body else ""
