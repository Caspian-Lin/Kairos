from runtime_config_fixture import runtime_config

"""Exercise workspace containment and quotas on real temporary directories."""

import json
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import pytest

from kairos.config import WorkspaceConfig
from kairos.sandbox.workspace import BotWorkspaceSandbox, WorkspacePathError, WorkspaceQuotaError


def _workspace(root: Path, **limits: int) -> BotWorkspaceSandbox:
    return BotWorkspaceSandbox(
        "bot", runtime_config(WorkspaceConfig, root_dir=str(root), enabled=True, **limits)
    )


def test_workspace_is_scoped_and_indexes_metadata(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    assert not workspace.root.exists()
    assert workspace.list_files() == []
    assert workspace.usage()["total_bytes"] == 0

    entry = workspace.write_file("artworks/day/picture.png", b"image", caption="雨天", tags=["云"])
    assert workspace.root == tmp_path / "bot" / "workspace"
    assert workspace.resolve_path(entry.rel_path) == workspace.root / entry.rel_path
    assert workspace.read_file(entry.rel_path) == b"image"
    workspace.mark_shared(entry.rel_path)
    assert _workspace(tmp_path).list_files() == [entry.model_copy(update={"shared": True})]
    assert _workspace(tmp_path).list_files("notes") == []

    index = json.loads((workspace.root / ".index.json").read_text())
    assert index[entry.rel_path]["shared"] is True
    other = BotWorkspaceSandbox(
        "other", runtime_config(WorkspaceConfig, root_dir=str(tmp_path), enabled=True)
    )
    assert other.list_files() == []
    workspace.delete_file(entry.rel_path)
    assert workspace.usage()["files"] == 0
    assert json.loads((workspace.root / ".index.json").read_text()) == {}


@pytest.mark.parametrize(
    "name",
    (
        "../outside.txt",
        "notes/../outside.txt",
        "/notes/a",
        "notes\\a",
        "notes//a",
        "notes/.a",
        "a",
        "",
    ),
)
def test_invalid_relative_paths_are_rejected_before_creating_dirs(
    tmp_path: Path, name: str
) -> None:
    workspace = _workspace(tmp_path)
    with pytest.raises(WorkspacePathError):
        workspace.write_file(name, b"x")
    with pytest.raises(WorkspacePathError):
        workspace.read_file(name)
    assert not workspace.root.exists()


def test_symlinks_and_hard_links_are_never_opened(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    workspace.write_file("notes/local.txt", b"local")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside")
    (workspace.root / "notes/link.txt").symlink_to(outside)
    (workspace.root / "notes/linked-dir").symlink_to(tmp_path, target_is_directory=True)
    (workspace.root / "notes/hard.txt").hardlink_to(outside)

    for rel_path in ("notes/link.txt", "notes/linked-dir/outside.txt", "notes/hard.txt"):
        for operation in (workspace.resolve_path, workspace.read_file, workspace.delete_file):
            with pytest.raises(WorkspacePathError):
                operation(rel_path)
        with pytest.raises(WorkspacePathError):
            workspace.write_file(rel_path, b"new")
    assert [item.rel_path for item in workspace.list_files()] == ["notes/local.txt"]
    assert outside.read_text() == "outside"
    with pytest.raises(WorkspacePathError):
        BotWorkspaceSandbox(
            "../invalid", runtime_config(WorkspaceConfig, root_dir=str(tmp_path), enabled=True)
        )


def test_workspace_quota_accounts_for_overwrites_and_external_files(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path, max_file_bytes=5, max_total_bytes=7, max_files=2)
    workspace.write_file("notes/a.txt", b"12345")
    external = workspace.root / "notes/external.txt"
    external.write_bytes(b"12")
    assert workspace.usage()["total_bytes"] == 7

    with pytest.raises(WorkspaceQuotaError):
        workspace.write_file("notes/a.txt", b"123456")
    workspace.write_file("notes/a.txt", b"1")
    # The manually copied file counts even though it has no metadata yet.
    with pytest.raises(WorkspaceQuotaError):
        workspace.write_file("notes/b.txt", b"1")
    external.unlink()
    workspace.write_file("notes/b.txt", b"12345")
    with pytest.raises(WorkspaceQuotaError):
        workspace.write_file("notes/a.txt", b"123")
    assert workspace.usage()["total_bytes"] == 6


def test_concurrent_writers_share_one_quota(tmp_path: Path) -> None:
    first = _workspace(tmp_path, max_files=1)
    second = _workspace(tmp_path, max_files=1)
    with ThreadPoolExecutor(max_workers=2) as threads:
        writes = [
            threads.submit(partial(workspace.write_file, f"notes/{index}.txt", b"value"))
            for index, workspace in enumerate((first, second))
        ]
        outcomes = [operation.exception(timeout=3) for operation in writes]
    assert outcomes.count(None) == 1
    assert sum(isinstance(outcome, WorkspaceQuotaError) for outcome in outcomes) == 1
    assert first.usage()["files"] == 1


def test_content_addressed_reuses_file_at_quota_and_rejects_unsafe_extension(
    tmp_path: Path,
) -> None:
    workspace = _workspace(tmp_path, max_files=1, max_file_bytes=5, max_total_bytes=5)
    digest, entry = workspace.write_content_addressed(b"abcde", "PNG", caption="first")
    assert entry.rel_path == f"media/{digest[:2]}/{digest}.png"
    assert workspace.write_content_addressed(b"abcde", ".png", caption="other") == (digest, entry)
    assert workspace.list_files("media") == [entry]
    assert workspace.read_file(entry.rel_path) == b"abcde"
    assert workspace.usage()["files"] == 1
    for data in (b"f", b"123456"):
        with pytest.raises(WorkspaceQuotaError):
            workspace.write_content_addressed(data, ".png")
    with pytest.raises(WorkspacePathError):
        workspace.write_content_addressed(b"abcde", "../escape")
    workspace.delete_file(entry.rel_path)
    assert workspace.list_files("media") == []


def test_content_addressed_checks_digest_path_and_directory_links(tmp_path: Path) -> None:
    workspace = _workspace(tmp_path)
    _, entry = workspace.write_content_addressed(b"image", ".png")
    file = workspace.resolve_path(entry.rel_path)
    file.write_bytes(b"altered")
    with pytest.raises(WorkspacePathError, match="digest"):
        workspace.write_content_addressed(b"image", ".png")
    file.unlink()
    external = tmp_path / "external.png"
    external.write_bytes(b"image")
    file.symlink_to(external)
    with pytest.raises(WorkspacePathError):
        workspace.write_content_addressed(b"image", ".png")
    file.unlink()
    file.parent.rmdir()
    file.parent.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(WorkspacePathError):
        workspace.write_content_addressed(b"image", ".png")
    assert external.read_bytes() == b"image"
