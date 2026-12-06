"""Build a small catalog of locally managed image reactions."""

import asyncio
import re
from pathlib import PurePosixPath

from kairos.config import BotProfile
from kairos.media import MediaIntakeService
from kairos.models import InspirationItem, WorkspaceFileEntry
from kairos.protocols import WorkspaceSandboxProtocol
from kairos.sandbox.workspace import is_workspace_image


class StickerCurator:
    def __init__(self, media_service: MediaIntakeService | None = None) -> None:
        self._media_service = media_service

    async def run(
        self, profile: BotProfile, workspace: WorkspaceSandboxProtocol
    ) -> list[InspirationItem]:
        if profile.workspace.enabled:
            await self.directory_summary(workspace)
            if self._media_service is not None:
                await self._media_service.sync_operator_files(profile.bot_id)
        return []

    async def directory_summary(
        self, workspace: WorkspaceSandboxProtocol, *, limit: int = 12
    ) -> list[WorkspaceFileEntry]:
        if limit <= 0:
            return []
        return await asyncio.to_thread(_index_stickers, workspace, limit)


def _index_stickers(workspace: WorkspaceSandboxProtocol, limit: int) -> list[WorkspaceFileEntry]:
    labels: dict[str, list[str]] = {}
    stickers = []
    for entry in workspace.list_files("stickers"):
        if not is_workspace_image(entry.rel_path):
            continue
        if not entry.tags:
            stem = PurePosixPath(entry.rel_path).stem
            tags = list(dict.fromkeys(word[:32] for word in re.split(r"[\s_-]+", stem) if word))[:8]
            if tags:
                labels[entry.rel_path] = tags
                entry = entry.model_copy(update={"tags": tags})
        stickers.append(entry)
    if labels:
        workspace.index_tags(labels)
    return sorted(stickers, key=lambda item: item.created_at, reverse=True)[:limit]
