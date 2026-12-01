"""Read and atomically replace the same YAML file used by the runtime."""

import hashlib
import os
import stat
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock

from kairos.config import load_bot_profile, parse_global_config

MAX_YAML_BYTES = 256 * 1024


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

    def validate(self, source: str) -> None:
        load_bot_profile(parse_global_config(source, self.path))

    def save(self, source: str, revision: str) -> str:
        data = source.encode("utf-8")
        if len(data) > MAX_YAML_BYTES:
            raise ValueError("YAML 文件超过 256 KiB")
        self.validate(source)
        with self._lock:
            previous, current_revision, mode = self._read()
            if revision != current_revision:
                raise ConfigConflict("磁盘上的 YAML 已有改动。请读取最新内容后再编辑。")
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
