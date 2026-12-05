"""Read and atomically replace the same YAML file used by the runtime."""

import hashlib
import json
import os
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock

import yaml

from kairos.config import (
    _ENV_PLACEHOLDER,
    ConfigSyntaxError,
    _ConfigLoader,
    load_bot_profile,
    parse_global_config,
)

MAX_YAML_BYTES = 256 * 1024
_KEY_MASK = "[stored web API key "


def _web_key_scalars(source: str, path: Path) -> list[yaml.ScalarToken]:
    """Locate the literal value tokens, preserving anchors, aliases, and comments."""
    loader = _ConfigLoader(source)
    try:

        def values(nodes: list[yaml.Node], names: set[str]) -> list[yaml.Node]:
            matches: list[yaml.Node] = []
            pending = list(nodes)
            seen = set()
            while pending:
                node = pending.pop()
                if not isinstance(node, yaml.MappingNode) or id(node) in seen:
                    continue
                seen.add(id(node))
                for key, value in node.value:
                    if key.tag == "tag:yaml.org,2002:merge":
                        pending.extend(
                            value.value if isinstance(value, yaml.SequenceNode) else [value]
                        )
                    elif isinstance(key, yaml.ScalarNode) and key.value in names:
                        matches.append(value)
            return matches

        root = loader.get_single_node()
        nodes = values([root], {"bot"})
        nodes = values(nodes, {"anya", "strict"})
        nodes = values(values(nodes, {"subagents"}), {"web"})
        ends = {
            node.end_mark.index
            for node in values(nodes, {"api_key"})
            if isinstance(node, yaml.ScalarNode)
            and node.value
            and not _ENV_PLACEHOLDER.fullmatch(node.value)
        }
        if not ends:
            return []
        return [
            token
            for token in yaml.scan(source, Loader=_ConfigLoader)
            if isinstance(token, yaml.ScalarToken) and token.end_mark.index in ends
        ]
    except yaml.MarkedYAMLError as exc:
        raise ConfigSyntaxError(path, exc) from None
    except RecursionError:
        raise ValueError("YAML 锚点或别名嵌套过深") from None
    finally:
        loader.dispose()


def _replace_scalars(source: str, entries: list[tuple[yaml.ScalarToken, str]]) -> str:
    for token, replacement in reversed(entries):
        start, end = token.start_mark.index, token.end_mark.index
        original = source[start:end]
        trailing = original[len(original.rstrip()) :]
        source = source[:start] + replacement + trailing + source[end:]
    return source


class ConfigConflict(ValueError):
    pass


class YamlConfigFile:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._lock = Lock()

    def _read(self) -> tuple[str, str, int]:
        descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            metadata = os.fstat(stream.fileno())
            if not stat.S_ISREG(metadata.st_mode):
                raise ValueError("配置必须是普通 YAML 文件")
            data = stream.read(MAX_YAML_BYTES + 1)
        if len(data) > MAX_YAML_BYTES:
            raise ValueError("YAML 文件超过 256 KiB")
        return (
            data.decode("utf-8"),
            hashlib.sha256(data).hexdigest(),
            stat.S_IMODE(metadata.st_mode),
        )

    def read(self) -> tuple[str, str]:
        source, revision, _ = self._read()
        return source, revision

    def read_for_admin(self) -> tuple[str, str, ValueError | None]:
        source, revision = self.read()
        try:
            keys = _web_key_scalars(source, self.path)
        except ConfigSyntaxError as exc:
            # The editor can still show a broken draft if it has no potential credential field.
            try:
                has_key = any(
                    isinstance(token, yaml.ScalarToken) and token.value == "api_key"
                    for token in yaml.scan(source)
                )
            except yaml.YAMLError:
                has_key = True
            return "" if has_key else source, revision, exc
        public = _replace_scalars(
            source,
            [(token, json.dumps(f"{_KEY_MASK}{index}]")) for index, token in enumerate(keys)],
        )
        try:
            self.validate(source)
        except ValueError as exc:
            return public, revision, exc
        return public, revision, None

    def validate(self, source: str) -> None:
        load_bot_profile(parse_global_config(source, self.path))

    def save(self, source: str, revision: str) -> str:
        if len(source.encode("utf-8")) > MAX_YAML_BYTES:
            raise ValueError("YAML 文件超过 256 KiB")
        with self._lock:
            previous, current_revision, mode = self._read()
            if revision != current_revision:
                raise ConfigConflict("磁盘上的 YAML 已有改动。请读取最新内容后再编辑。")
            if _KEY_MASK in source:
                stored = {
                    f"{_KEY_MASK}{index}]": previous[
                        token.start_mark.index : token.end_mark.index
                    ].rstrip()
                    for index, token in enumerate(_web_key_scalars(previous, self.path))
                }
                replacements = []
                for token in _web_key_scalars(source, self.path):
                    if token.value.startswith(_KEY_MASK):
                        if token.value not in stored:
                            raise ValueError("无法恢复已保存的网页搜索密钥")
                        replacements.append((token, stored[token.value]))
                source = _replace_scalars(source, replacements)
            data = source.encode("utf-8")
            if len(data) > MAX_YAML_BYTES:
                raise ValueError("YAML 文件超过 256 KiB")
            self.validate(source)
            if source == previous:
                return current_revision

            temporary = None
            try:
                with NamedTemporaryFile(dir=self.path.parent, delete=False) as stream:
                    temporary = Path(stream.name)
                    os.fchmod(stream.fileno(), mode)
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                _, current_revision, _ = self._read()
                if revision != current_revision:
                    raise ConfigConflict("磁盘上的 YAML 已有改动。请读取最新内容后再编辑。")
                temporary.replace(self.path)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
        return hashlib.sha256(data).hexdigest()
