import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

from kairos.config import DrawSubAgentConfig, SubAgentsConfig, WebSubAgentConfig
from kairos.models import AsyncToolRequest, NormalizedMessage
from kairos.subagent import manager as job_manager
from kairos.subagent.manager import AsyncToolManager
from kairos.subagent.types import SubAgentRunResult
from kairos.telemetry.trace_store import PipelineTraceStore


def _origin():
    now = datetime.now(UTC)
    return NormalizedMessage(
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


async def test_autonomous_draw_cooldown_is_scoped_to_group_and_initiator(tmp_path, monkeypatch):
    now = 200.0
    monkeypatch.setattr(job_manager, "monotonic", lambda: now)
    config = SubAgentsConfig(enabled=True, draw=DrawSubAgentConfig(enabled=True))
    runner = Mock(run=AsyncMock(return_value=SubAgentRunResult("done")))
    manager = AsyncToolManager("bot", config, {"draw": runner}, root=tmp_path)
    autonomous = AsyncToolRequest(name="draw", text="小猫", initiator="bot_autonomous")
    requested = AsyncToolRequest(name="draw", text="小猫")
    origin = _origin()
    delivered = AsyncMock()
    try:
        first = manager.submit(autonomous, origin, 0, 1, "excerpt", delivered)
        assert first is not None and first.initiator == "bot_autonomous"
        assert not first.requester_qq and not first.requester_alias
        await asyncio.gather(*manager._tasks.values())
        assert manager.submit(autonomous, origin, 0, 1, "excerpt", delivered) is None
        assert manager.can_submit(1, requested)
        other = origin.model_copy(update={"group_id": 2})
        assert manager.submit(autonomous, other, 0, 1, "excerpt", delivered) is not None
        now += config.draw.autonomous_cooldown_seconds
        assert manager.can_submit(1, autonomous)
    finally:
        await manager.shutdown()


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
    origin = _origin()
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
