"""Load configured skill text and maintain bounded, recoverable agent notes."""

from contextlib import suppress
from fcntl import LOCK_EX, flock
from pathlib import Path

from kairos.sandbox.workspace import _absolute_directory, _read_bytes, _replace_bytes

_MAX_SKILL_BYTES = 64 * 1024
_BACKUP_COUNT = 5


class SkillStore:
    def __init__(
        self,
        default_skill: str,
        *,
        skill_path: str = "",
        note_path: str = "",
        note_max_chars: int = 4000,
    ) -> None:
        self.default_skill = default_skill
        self.skill = Path(skill_path).expanduser().absolute() if skill_path else None
        self.note = Path(note_path).expanduser().absolute() if note_path else None
        if self.note is not None and self.note == self.skill:
            raise ValueError("A skill file cannot also be the editable note")
        self.note_max_chars = note_max_chars

    @staticmethod
    def _read(path: Path, limit: int) -> str:
        with _absolute_directory(path.parent) as directory:
            return _read_bytes(directory, path.name, limit).decode()

    def load_skill(self) -> str:
        if self.skill is not None:
            with suppress(FileNotFoundError):
                return self._read(self.skill, _MAX_SKILL_BYTES)
        return self.default_skill

    def load_note(self) -> str:
        if self.note is not None:
            with suppress(FileNotFoundError):
                return self._read(self.note, self.note_max_chars * 4)[: self.note_max_chars]
        return ""

    def update_note(self, text: str) -> None:
        if self.note is None:
            raise ValueError("No editable note is configured")
        if len(text) > self.note_max_chars:
            raise ValueError("The note exceeds its character limit")
        data = text.encode()
        limit = self.note_max_chars * 4
        name = self.note.name

        def backup(index: int) -> str:
            return f".{name}.bak" if index == 1 else f".{name}.bak.{index}"

        with _absolute_directory(self.note.parent, create=True) as directory:
            flock(directory, LOCK_EX)
            with suppress(FileNotFoundError):
                previous = _read_bytes(directory, name, limit)
                if previous == data:
                    return
                for index in range(_BACKUP_COUNT, 1, -1):
                    with suppress(FileNotFoundError):
                        older = _read_bytes(directory, backup(index - 1), limit)
                        _replace_bytes(directory, backup(index), older)
                _replace_bytes(directory, backup(1), previous)
            _replace_bytes(directory, name, data)
