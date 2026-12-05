from pathlib import Path
from uuid import uuid4

import pytest

from kairos.sandbox.workspace import WorkspacePathError, WorkspaceQuotaError
from kairos.subagent.skill_store import SkillStore
from kairos.subagent.workspace import JobWorkspace


async def test_workspace_isolation_paths_quotas_and_tools(tmp_path: Path) -> None:
    first = JobWorkspace(tmp_path, "bot", uuid4().hex, max_file_bytes=64, max_total_bytes=70)
    second = JobWorkspace(tmp_path, "bot", uuid4().hex)
    first.prepare()
    second.prepare()
    tools = {tool.name: tool.handler for tool in first.tool_specs()}
    await tools["write_file"](path="pages/site.md", text="alpha\nbeta\nalpha2")
    assert (await tools["list_files"]()).text == '["pages/site.md"]'
    assert (await tools["read_file"](path="pages/site.md", offset=1, limit=1)).text == "beta"
    await tools["edit_file"](path="pages/site.md", target="beta", replacement="gamma")
    assert first.grep_files("alpha") == ["pages/site.md:1: alpha", "pages/site.md:3: alpha2"]
    assert first.grep_files(r"^alpha\d$", use_regex=True) == ["pages/site.md:3: alpha2"]
    with pytest.raises(ValueError, match="once"):
        first.edit_file("pages/site.md", "alpha", "new")
    assert not second.list_files()
    with pytest.raises(WorkspacePathError):
        second.write_file(f"../{first.root.name}/secret", "bad")
    (second.root / "link").symlink_to(first.root / "pages", target_is_directory=True)
    with pytest.raises(WorkspacePathError):
        second.read_file("link/site.md")
    (second.root / "file.md").symlink_to(first.root / "pages/site.md")
    with pytest.raises(WorkspacePathError):
        second.write_file("file.md", "bad")
    with pytest.raises(WorkspaceQuotaError):
        first.write_file("large.md", "a" * 65)
    with pytest.raises(WorkspaceQuotaError):
        first.write_file("total.md", "b" * 64)
    first.cleanup(keep_recent=0, active={second.root.name})
    assert not first.root.exists() and second.root.exists()


def test_workspace_binary_io_and_resolution_use_same_boundaries(tmp_path: Path) -> None:
    workspace = JobWorkspace(tmp_path, "bot", uuid4().hex, max_file_bytes=8, max_total_bytes=10)
    workspace.prepare()
    draft = "drafts/pixels.png"
    data = b"\x89PNG\r\n\x1a\n"
    workspace.write_bytes(draft, data)
    assert workspace.read_bytes(draft) == data
    assert workspace.resolve_path(draft) == workspace.root / draft
    with pytest.raises(WorkspaceQuotaError):
        workspace.write_bytes(draft, data + b"!")
    with pytest.raises(WorkspaceQuotaError):
        workspace.write_bytes("too-much", b"abc")
    with pytest.raises(WorkspacePathError):
        workspace.write_bytes("../escaped", b"bad")
    (workspace.root / "link").symlink_to(workspace.root / draft)
    (workspace.root / "linked-dir").symlink_to(workspace.root / "drafts", target_is_directory=True)
    for path in ("link", "linked-dir/pixels.png", "../outside", str(workspace.root / draft)):
        with pytest.raises(WorkspacePathError):
            workspace.read_bytes(path)
        with pytest.raises(WorkspacePathError):
            workspace.resolve_path(path)
    (workspace.root / draft).write_bytes(data + b"!")
    with pytest.raises(WorkspaceQuotaError):
        workspace.read_bytes(draft)
    with pytest.raises(WorkspaceQuotaError):
        workspace.resolve_path(draft)


def test_skill_store_read_only_and_note_backup_rotation(tmp_path: Path) -> None:
    note = tmp_path / "note.md"
    skill = tmp_path / "SKILL.md"
    store = SkillStore("built-in", note_path=str(note), skill_path=str(skill), note_max_chars=6)
    assert store.load_skill() == "built-in"
    assert store.load_note() == ""
    skill.write_text("custom")
    for index in range(8):
        store.update_note(f"笔记{index}")
    assert store.load_skill() == "custom" and skill.read_text() == "custom"
    assert store.load_note() == "笔记7"
    assert (tmp_path / ".note.md.bak").read_text() == "笔记6"
    assert (tmp_path / ".note.md.bak.5").read_text() == "笔记2"
    assert len(list(tmp_path.glob(".note.md.bak*"))) == 5
    with pytest.raises(ValueError, match="limit"):
        store.update_note("超" * 7)
    assert store.load_note() == "笔记7"
