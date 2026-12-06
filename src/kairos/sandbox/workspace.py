"""Bounded file storage for a bot's artworks, stickers, and notes."""

import errno
import json
import os
import re
import stat
from collections.abc import Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager, suppress
from datetime import UTC, datetime
from fcntl import LOCK_EX, LOCK_SH, flock
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from kairos.config import WorkspaceConfig
from kairos.models import WorkspaceCategory, WorkspaceFileEntry

_CATEGORIES: tuple[WorkspaceCategory, ...] = ("artworks", "stickers", "notes", "media")
_INDEX = ".index.json"
_OPEN_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_OPEN_FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
_MAX_DEPTH = 12
_MAX_REL_PATH_BYTES = 512
_IMAGE_EXTENSIONS = frozenset({".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"})


class WorkspacePathError(ValueError):
    """The requested path does not identify a workspace file."""


class WorkspaceQuotaError(ValueError):
    """A workspace operation would exceed a configured quota."""


def is_workspace_image(rel_path: str) -> bool:
    return Path(rel_path).suffix.lower() in _IMAGE_EXTENSIONS


def _valid_component(component: str) -> bool:
    return (
        bool(component)
        and not component.startswith(".")
        and not any(char in component for char in "/\\:")
        and all(ord(char) >= 32 and ord(char) != 127 for char in component)
    )


def _tags(tags: Sequence[str]) -> list[str]:
    return list(dict.fromkeys(tag.strip()[:32] for tag in tags[:12] if tag.strip()))


def _path_parts(rel_path: str) -> tuple[WorkspaceCategory, list[str]]:
    parts = rel_path.split("/")
    category = next((item for item in _CATEGORIES if item == parts[0]), None)
    if (
        category is None
        or not 2 <= len(parts) <= _MAX_DEPTH
        or len(os.fsencode(rel_path)) > _MAX_REL_PATH_BYTES
        or not all(_valid_component(part) for part in parts)
    ):
        raise WorkspacePathError("Expected a path under artworks, stickers, notes, or media")
    return category, parts


@contextmanager
def _directory(
    path: str | Path, *, parent: int | None = None, create: bool = False
) -> Iterator[int]:
    if create:
        with suppress(FileExistsError):
            os.mkdir(path, mode=0o700, dir_fd=parent)
    try:
        descriptor = os.open(path, _OPEN_DIRECTORY, dir_fd=parent)
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.ENOTDIR}:
            raise WorkspacePathError("Workspace directories must not be symlinks") from exc
        raise
    try:
        yield descriptor
    finally:
        os.close(descriptor)


@contextmanager
def _parent(root: int, parts: Sequence[str], *, create: bool = False) -> Iterator[int]:
    with ExitStack() as stack:
        parent = root
        for part in parts:
            parent = stack.enter_context(_directory(part, parent=parent, create=create))
        yield parent


@contextmanager
def _absolute_directory(path: Path, *, create: bool = False) -> Iterator[int]:
    """Open every path component without following links, including ancestors."""
    path = path.absolute()
    if ".." in path.parts:
        raise WorkspacePathError("Directory traversal is not allowed")
    with _directory(path.anchor) as anchor, _parent(anchor, path.parts[1:], create=create) as fd:
        yield fd


def _check_file(info: os.stat_result, limit: int) -> None:
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise WorkspacePathError("Workspace files must be regular files without links")
    if info.st_size > limit:
        raise WorkspaceQuotaError("Workspace file exceeds the per-file quota")


def _read_bytes(parent: int, name: str, limit: int) -> bytes:
    try:
        descriptor = os.open(name, _OPEN_FILE, dir_fd=parent)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise WorkspacePathError("Workspace files must not be symlinks") from exc
        raise
    with os.fdopen(descriptor, "rb") as stream:
        _check_file(os.fstat(stream.fileno()), limit)
        data = stream.read(limit + 1)
        if len(data) > limit:
            raise WorkspaceQuotaError("Workspace file exceeds the per-file quota")
        return data


def _replace_bytes(parent: int, name: str, data: bytes) -> None:
    temporary = f".tmp-{uuid4().hex}"
    descriptor = os.open(
        temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode=0o600, dir_fd=parent
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
        os.replace(temporary, name, src_dir_fd=parent, dst_dir_fd=parent)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=parent)


def _scan(directory: int, prefix: str, depth: int) -> Iterator[tuple[str, os.stat_result]]:
    with os.scandir(directory) as entries:
        for entry in entries:
            rel_path = f"{prefix}/{entry.name}"
            if not _valid_component(entry.name) or len(os.fsencode(rel_path)) > _MAX_REL_PATH_BYTES:
                continue
            try:
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    yield rel_path, info
                elif stat.S_ISDIR(info.st_mode) and depth < _MAX_DEPTH:
                    with _directory(entry.name, parent=directory) as child:
                        yield from _scan(child, rel_path, depth + 1)
            except (FileNotFoundError, WorkspacePathError):
                # External edits can remove directory entries while they are listed.
                continue


class BotWorkspaceSandbox:
    """Use per-bot directories and enforce quotas across concurrent workspace operations.

    Call disk operations from the slow brain or offload them to a worker thread.
    """

    def __init__(self, bot_id: str, config: WorkspaceConfig) -> None:
        if not _valid_component(bot_id) or len(os.fsencode(bot_id)) > 255:
            raise WorkspacePathError("Invalid workspace bot ID")
        self._config = config
        self._base = Path(config.root_dir).expanduser().resolve()
        self._bot_id = bot_id
        self.root = self._base / bot_id / "workspace"
        self._index_limit = min(2 * 1024 * 1024, 4096 * config.max_files)

    @contextmanager
    def _workspace(self, *, write: bool = False, create: bool = False) -> Iterator[int]:
        if not self._config.enabled:
            raise WorkspacePathError("Workspace is disabled")
        if create:
            self._base.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (
            _directory(self._base) as base,
            _directory(self._bot_id, parent=base, create=create) as bot,
            _directory("workspace", parent=bot, create=create) as root,
        ):
            flock(root, LOCK_EX if write else LOCK_SH)
            yield root

    def _scan_files(
        self, root: int, categories: Sequence[WorkspaceCategory]
    ) -> Iterator[tuple[WorkspaceCategory, str, os.stat_result]]:
        for category in categories:
            try:
                with _directory(category, parent=root) as directory:
                    for rel_path, info in _scan(directory, category, 2):
                        yield category, rel_path, info
            except (FileNotFoundError, WorkspacePathError):
                continue

    def _index(self, root: int) -> dict[str, WorkspaceFileEntry]:
        try:
            raw = json.loads(_read_bytes(root, _INDEX, self._index_limit))
        except (FileNotFoundError, UnicodeError, ValueError) as exc:
            if isinstance(exc, (WorkspacePathError, WorkspaceQuotaError)):
                raise
            return {}
        if not isinstance(raw, dict):
            return {}
        index: dict[str, WorkspaceFileEntry] = {}
        for rel_path, row in raw.items():
            try:
                category, _parts = _path_parts(rel_path)
                item = WorkspaceFileEntry.model_validate(row)
                if item.rel_path == rel_path and item.category == category:
                    index[rel_path] = item
            except ValueError:
                continue
        return index

    def _encoded_index(self, index: dict[str, WorkspaceFileEntry]) -> bytes:
        data = json.dumps(
            {key: item.model_dump(mode="json") for key, item in index.items()},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        if len(data) > self._index_limit:
            raise WorkspaceQuotaError("Workspace metadata quota exceeded")
        return data

    @staticmethod
    def _entry(
        category: WorkspaceCategory, rel_path: str, info: os.stat_result
    ) -> WorkspaceFileEntry:
        return WorkspaceFileEntry(
            category=category,
            rel_path=rel_path,
            size_bytes=info.st_size,
            created_at=datetime.fromtimestamp(info.st_mtime, UTC),
        )

    def resolve_path(self, rel_path: str) -> Path:
        _category, parts = _path_parts(rel_path)
        with self._workspace() as root, _parent(root, parts[:-1]) as parent:
            info = os.stat(parts[-1], dir_fd=parent, follow_symlinks=False)
            _check_file(info, self._config.max_file_bytes)
            path = self.root.joinpath(*parts)
            resolved = path.resolve(strict=True)
            if resolved != path or not resolved.is_relative_to(self.root):
                raise WorkspacePathError("Workspace file is outside the workspace")
            return resolved

    def read_file(self, rel_path: str) -> bytes:
        _category, parts = _path_parts(rel_path)
        with self._workspace() as root, _parent(root, parts[:-1]) as parent:
            return _read_bytes(parent, parts[-1], self._config.max_file_bytes)

    def write_file(
        self,
        rel_path: str,
        data: bytes,
        *,
        caption: str = "",
        tags: Sequence[str] = (),
    ) -> WorkspaceFileEntry:
        return self._write_file(rel_path, data, caption=caption, tags=tags)

    def write_content_addressed(
        self, data: bytes, extension: str, *, caption: str = "", tags: Sequence[str] = ()
    ) -> tuple[str, WorkspaceFileEntry]:
        extension = "." + extension.lower().removeprefix(".")
        if not re.fullmatch(r"\.[a-z0-9]{1,10}", extension):
            raise WorkspacePathError("Invalid content-addressed file extension")
        digest = sha256(data).hexdigest()
        rel_path = f"media/{digest[:2]}/{digest}{extension}"
        return digest, self._write_file(rel_path, data, caption=caption, tags=tags, reuse=True)

    def _write_file(
        self, rel_path: str, data: bytes, *, caption: str, tags: Sequence[str], reuse: bool = False
    ) -> WorkspaceFileEntry:
        category, parts = _path_parts(rel_path)
        if len(data) > self._config.max_file_bytes:
            raise WorkspaceQuotaError("Workspace file exceeds the per-file quota")
        with self._workspace(write=True, create=True) as root:
            total, count = len(data), 1
            index = self._index(root)
            existing: set[str] = set()
            for _category, path, info in self._scan_files(root, _CATEGORIES):
                if path != rel_path:
                    total += info.st_size
                    count += 1
                    if count > self._config.max_files or total > self._config.max_total_bytes:
                        raise WorkspaceQuotaError("Workspace capacity exceeded")
                existing.add(path)
            if total > self._config.max_total_bytes:
                raise WorkspaceQuotaError("Workspace capacity exceeded")
            with _parent(root, parts[:-1], create=True) as parent:
                name = parts[-1]
                with suppress(FileNotFoundError):
                    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                    _check_file(info, self._config.max_file_bytes)
                    if reuse:
                        if _read_bytes(parent, name, self._config.max_file_bytes) != data:
                            raise WorkspacePathError(
                                "Content-addressed file does not match its digest"
                            )
                        return index.get(rel_path) or self._entry(category, rel_path, info)
                entry = WorkspaceFileEntry(
                    category=category,
                    rel_path=rel_path,
                    size_bytes=len(data),
                    created_at=datetime.now(UTC),
                    caption=caption.strip()[:300],
                    tags=_tags(tags),
                )
                index = {path: item for path, item in index.items() if path in existing}
                index[rel_path] = entry
                new_index = self._encoded_index(index)
                _replace_bytes(parent, name, data)
                _replace_bytes(root, _INDEX, new_index)
                return entry

    def list_files(self, category: str | None = None) -> list[WorkspaceFileEntry]:
        categories = tuple(item for item in _CATEGORIES if category in (None, item))
        if not categories:
            raise WorkspacePathError("Invalid workspace category")
        entries: list[WorkspaceFileEntry] = []
        try:
            with self._workspace() as root:
                index = self._index(root)
                for name, rel_path, info in self._scan_files(root, categories):
                    if info.st_size > self._config.max_file_bytes or info.st_nlink != 1:
                        continue
                    entry = index.get(rel_path)
                    entries.append(
                        entry.model_copy(update={"size_bytes": info.st_size})
                        if entry is not None
                        else self._entry(name, rel_path, info)
                    )
                    if len(entries) >= self._config.max_files:
                        break
        except FileNotFoundError:
            pass
        return sorted(entries, key=lambda item: item.rel_path)

    def usage(self) -> dict[str, int]:
        count = total = 0
        try:
            with self._workspace() as root:
                for _category, _path, info in self._scan_files(root, _CATEGORIES):
                    count += 1
                    total += info.st_size
        except FileNotFoundError:
            pass
        return {
            "files": count,
            "total_bytes": total,
            "max_files": self._config.max_files,
            "max_total_bytes": self._config.max_total_bytes,
            "max_file_bytes": self._config.max_file_bytes,
        }

    def delete_file(self, rel_path: str) -> None:
        _category, parts = _path_parts(rel_path)
        with self._workspace(write=True) as root, _parent(root, parts[:-1]) as parent:
            name = parts[-1]
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
            # Oversized files can be deleted to recover quota.
            _check_file(info, info.st_size)
            index = self._index(root)
            index.pop(rel_path, None)
            new_index = self._encoded_index(index)
            os.unlink(name, dir_fd=parent)
            _replace_bytes(root, _INDEX, new_index)

    def mark_shared(self, rel_path: str) -> None:
        category, parts = _path_parts(rel_path)
        with self._workspace(write=True) as root, _parent(root, parts[:-1]) as parent:
            info = os.stat(parts[-1], dir_fd=parent, follow_symlinks=False)
            _check_file(info, self._config.max_file_bytes)
            index = self._index(root)
            entry = index.get(rel_path) or self._entry(category, rel_path, info)
            index[rel_path] = entry.model_copy(update={"shared": True})
            _replace_bytes(root, _INDEX, self._encoded_index(index))

    def index_tags(self, labels: Mapping[str, Sequence[str]]) -> None:
        """Fill absent labels for operator-added files with one index update."""
        if not labels:
            return
        with self._workspace(write=True) as root:
            index = self._index(root)
            changed = False
            for rel_path, tags in labels.items():
                category, parts = _path_parts(rel_path)
                entry = index.get(rel_path)
                if entry is not None and entry.tags:
                    continue
                try:
                    with _parent(root, parts[:-1]) as parent:
                        info = os.stat(parts[-1], dir_fd=parent, follow_symlinks=False)
                        _check_file(info, self._config.max_file_bytes)
                except FileNotFoundError:
                    continue
                if entry is None:
                    entry = self._entry(category, rel_path, info)
                index[rel_path] = entry.model_copy(update={"tags": _tags(tags)})
                changed = True
            if changed:
                _replace_bytes(root, _INDEX, self._encoded_index(index))
