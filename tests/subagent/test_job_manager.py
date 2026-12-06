import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

from kairos.config import SubAgentsConfig, WebSubAgentConfig
from kairos.models import AsyncToolRequest, NormalizedMessage
from kairos.subagent.manager import AsyncToolManager
from kairos.telemetry.trace_store import PipelineTraceStore


async def test_manager_shutdown_cancels_running_job_and_releases_slot(tmp_path) -> None:
    started = asyncio.Event()
    abandoned = asyncio.Event()
    transitions = []

    async def run(_request):
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            abandoned.set()

    async def record(job):
        transitions.append(job.status)
        return True

    class Store:
        create_tool_job = AsyncMock(side_effect=record)
        mark_tool_job_running = AsyncMock(return_value=True)
        finish_tool_job = AsyncMock(side_effect=record)
        mark_tool_job_delivered = AsyncMock()
        cancel_stale_tool_jobs = AsyncMock(return_value=0)

    config = SubAgentsConfig(
        enabled=True,
        web=WebSubAgentConfig(enabled=True),
        max_concurrent_web_per_group=1,
        workspace_keep_recent=0,
    )
    traces = PipelineTraceStore()
    manager = AsyncToolManager(
        "bot",
        config,
        {"web": Mock(run=run)},
        root=tmp_path,
        store=Store(),
        trace_store=traces,
    )
    now = datetime.now(UTC)
    origin = NormalizedMessage(
        bot_id="bot",
        group_id=1,
        msg_id="2",
        last_msg_id="2",
        sender_qq=3,
        sender_alias="requester",
        content="search",
        reply_to_msg_id=None,
        is_bot=False,
        is_at_bot=True,
        is_reply_to_bot=False,
        is_peer_bot=False,
        created_at=now,
        latest_at=now,
    )
    tool = AsyncToolRequest(name="web", text="query")
    completion = AsyncMock()
    job = manager.submit(tool, origin, 1, 2, "excerpt", completion)
    assert job is not None
    assert manager.submit(tool, origin, 1, 2, "excerpt", completion) is None
    assert manager.has_capacity(2, "web")
    await asyncio.wait_for(started.wait(), 2)
    assert job.status == "running"
    await manager.shutdown()
    assert abandoned.is_set()
    assert job.status == "cancelled"
    assert transitions == ["queued", "cancelled"]
    assert not list((tmp_path / "bot" / "jobs").iterdir())
    completion.assert_not_awaited()
    Store.cancel_stale_tool_jobs.assert_awaited_once_with("bot")
    (trace,) = traces.list_recent()
    assert trace.event_type == "tool_job" and trace.outcome == "cancelled"
