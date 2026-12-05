"""Bounded per-job scratch files and the agent's filesystem tools."""

import asyncio
import json
import os
import re
import shutil
from collections.abc import Iterator
from collections.abc import Set as AbstractSet
from contextlib import contextmanager, suppress
from fcntl import LOCK_EX, LOCK_SH, flock
from pathlib import Path
from time import monotonic
from typing import Any

import regex  # type: ignore[import-untyped]

from kairos.sandbox.workspace import (
    WorkspacePathError,
    WorkspaceQuotaError,
    _absolute_directory,
    _check_file,
    _parent,
    _read_bytes,
    _replace_bytes,
    _scan,
    _valid_component,
)
from kairos.subagent.types import SubAgentToolOutput, SubAgentToolSpec

_JOB_ID = re.compile(r"[0-9a-f]{32}")


class JobWorkspace:
    def __init__(
        self,
        base: Path,
        bot_id: str,
        job_id: str,
        *,
        max_file_bytes: int = 2 * 1024**2,
        max_total_bytes: int = 12 * 1024**2,
    ) -> None:
        if not _valid_component(bot_id) or not _JOB_ID.fullmatch(job_id):
            raise WorkspacePathError("Invalid bot or job ID")
        self.jobs_dir = base.expanduser().absolute() / bot_id / "jobs"
        self.root = self.jobs_dir / job_id
        self._file_limit = max_file_bytes
        self._total_limit = max_total_bytes

    def prepare(self) -> None:
        with _absolute_directory(self.jobs_dir, create=True) as jobs:
            os.mkdir(self.root.name, mode=0o700, dir_fd=jobs)

    @contextmanager
    def _open(self, *, write: bool = False) -> Iterator[int]:
        with _absolute_directory(self.root) as directory:
            flock(directory, LOCK_EX if write else LOCK_SH)
            yield directory

    @staticmethod
    def _parts(path: str) -> list[str]:
        parts = path.split("/")
        if (
            len(parts) > 12
            or len(os.fsencode(path)) > 512
            or not all(_valid_component(part) for part in parts)
        ):
            raise WorkspacePathError("Expected a path relative to this job")
        return parts

    def _entries(self, root: int) -> list[tuple[str, os.stat_result]]:
        return sorted(_scan(root, "", 1))

    def list_files(self) -> list[str]:
        with self._open() as root:
            return [path.lstrip("/") for path, _ in self._entries(root)]

    def _read(self, root: int, path: str) -> str:
        return self._read_binary(root, path).decode()

    def _read_binary(self, root: int, path: str) -> bytes:
        *parents, name = self._parts(path)
        with _parent(root, parents) as parent:
            return _read_bytes(parent, name, self._file_limit)

    def read_bytes(self, path: str) -> bytes:
        with self._open() as root:
            return self._read_binary(root, path)

    def resolve_path(self, path: str) -> Path:
        *parents, name = self._parts(path)
        with self._open() as root, _parent(root, parents) as parent:
            _check_file(os.stat(name, dir_fd=parent, follow_symlinks=False), self._file_limit)
            return self.root.joinpath(*parents, name)

    def read_file(self, path: str, offset: int = 0, limit: int = 80) -> str:
        if type(offset) is not int or type(limit) is not int or offset < 0 or not 1 <= limit <= 200:
            raise ValueError("Use a nonnegative offset and a limit from 1 to 200")
        with self._open() as root:
            lines = self._read(root, path).splitlines()
        return "\n".join(lines[offset : offset + limit])[:12_000]

    def _write(self, root: int, path: str, data: bytes) -> None:
        *parents, name = self._parts(path)
        if len(data) > self._file_limit:
            raise WorkspaceQuotaError("Job file exceeds the per-file quota")
        entries = self._entries(root)
        other_files = [info for key, info in entries if key != "/" + path]
        if (
            len(other_files) >= 250
            or sum(info.st_size for info in other_files) + len(data) > self._total_limit
        ):
            raise WorkspaceQuotaError("Job workspace quota exceeded")
        with _parent(root, parents, create=True) as parent:
            with suppress(FileNotFoundError):
                _check_file(os.stat(name, dir_fd=parent, follow_symlinks=False), self._file_limit)
            _replace_bytes(parent, name, data)

    def write_file(self, path: str, text: str) -> None:
        self.write_bytes(path, text.encode())

    def write_bytes(self, path: str, data: bytes) -> None:
        with self._open(write=True) as root:
            self._write(root, path, data)

    def edit_file(self, path: str, target: str, replacement: str) -> None:
        with self._open(write=True) as root:
            text = self._read(root, path)
            index = text.find(target)
            if not target or index < 0 or text.find(target, index + 1) >= 0:
                raise ValueError("Exact target must occur once")
            self._write(root, path, text.replace(target, replacement, 1).encode())

    def grep_files(self, query: str, use_regex: bool = False) -> list[str]:
        if not 1 <= len(query) <= 200:
            raise ValueError("Search requires 1 to 200 characters")
        pattern = regex.compile(query) if use_regex else None
        hits: list[str] = []
        deadline = monotonic() + 0.25
        with self._open() as root:
            for path, _ in self._entries(root):
                path = path.lstrip("/")
                try:
                    text = self._read(root, path)
                except (UnicodeError, OSError, WorkspacePathError, WorkspaceQuotaError):
                    continue
                for index, line in enumerate(text.splitlines(), 1):
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        return hits
                    if pattern.search(line, timeout=remaining) if pattern else query in line:
                        hits.append(f"{path}:{index}: {line[:500]}")
                        if len(hits) == 20:
                            return hits
        return hits

    def cleanup(self, keep_recent: int, active: AbstractSet[str]) -> None:
        with _absolute_directory(self.jobs_dir) as jobs:
            with os.scandir(jobs) as entries:
                ordered = sorted(
                    (entry.stat(follow_symlinks=False).st_mtime_ns, entry.name)
                    for entry in entries
                    if _JOB_ID.fullmatch(entry.name) and entry.is_dir(follow_symlinks=False)
                )
            finished = [name for _, name in ordered if name not in active]
            for name in finished[: max(0, len(finished) - keep_recent)]:
                with suppress(FileNotFoundError):
                    # shutil uses directory descriptors and resists symlink replacement on Linux.
                    shutil.rmtree(name, dir_fd=jobs)

    def tool_specs(self, *, read_only_dirs: frozenset[str] = frozenset()) -> list[SubAgentToolSpec]:
        def check_writable(path: str) -> None:
            if self._parts(path)[0] in read_only_dirs:
                raise WorkspacePathError("This directory is reserved for tool output")

        async def list_files() -> SubAgentToolOutput:
            paths = await asyncio.to_thread(self.list_files)
            return SubAgentToolOutput(json.dumps(paths, ensure_ascii=False))

        async def read_file(path: str, offset: int = 0, limit: int = 80) -> SubAgentToolOutput:
            return SubAgentToolOutput(await asyncio.to_thread(self.read_file, path, offset, limit))

        async def write_file(path: str, text: str) -> SubAgentToolOutput:
            check_writable(path)
            await asyncio.to_thread(self.write_file, path, text)
            return SubAgentToolOutput("File written.")

        async def edit_file(path: str, target: str, replacement: str) -> SubAgentToolOutput:
            check_writable(path)
            await asyncio.to_thread(self.edit_file, path, target, replacement)
            return SubAgentToolOutput("File edited.")

        async def grep_files(query: str, use_regex: bool = False) -> SubAgentToolOutput:
            hits = await asyncio.to_thread(self.grep_files, query, use_regex)
            return SubAgentToolOutput("\n".join(hits) or "No matches.")

        return [
            SubAgentToolSpec("list_files", "List job files.", tool_parameters({}), list_files),
            SubAgentToolSpec(
                "read_file",
                "Read lines from a zero-based offset.",
                tool_parameters(
                    {"path": "string", "offset": "integer", "limit": "integer"},
                    ["path"],
                ),
                read_file,
            ),
            SubAgentToolSpec(
                "write_file",
                "Write UTF-8 text to a job file.",
                tool_parameters(
                    {"path": "string", "text": "string"},
                ),
                write_file,
            ),
            SubAgentToolSpec(
                "edit_file",
                "Replace one exact occurrence in a job file.",
                tool_parameters(
                    dict.fromkeys(("path", "target", "replacement"), "string"),
                ),
                edit_file,
            ),
            SubAgentToolSpec(
                "grep_files",
                "Find matching lines across job files.",
                tool_parameters(
                    {"query": "string", "use_regex": "boolean"},
                    ["query"],
                ),
                grep_files,
            ),
        ]


def tool_parameters(
    properties: dict[str, str], required: list[str] | None = None
) -> dict[str, Any]:
    return {
        "type": "object",
        "properties": {name: {"type": value} for name, value in properties.items()},
        "required": list(properties) if required is None else required,
        "additionalProperties": False,
    }
