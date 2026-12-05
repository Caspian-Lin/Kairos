"""Measure Kairos Core RSS during a bounded 3-bot M4 workload."""

import asyncio
import gc
import os
import shutil
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from itertools import count
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import structlog
import uvloop
import yaml
from structlog.processors import TimeStamper

from kairos.config import BotProfile, GlobalConfig, PostgresConfig, load_bot_profile
from kairos.main import MultiBotManager
from kairos.memory.pg_store import PgStore
from kairos.models import ChatMessage, LLMResult, MemoryTreeEdge, MemoryTreeNode, RawGroupEvent
from kairos.telemetry.audit_logger import AuditLogger
from kairos.telemetry.log_buffer import LogRingBuffer
from kairos.telemetry.trace_store import PipelineTraceStore

_BOTS = 3
_GROUPS_PER_BOT = 10
_ROUNDS = 17
_BATCH = 10
_MESSAGES = _BOTS * _GROUPS_PER_BOT * _ROUNDS * _BATCH
_RSS_LIMIT = 180_000_000
_MB = 1_000_000


@contextmanager
def disposable_database() -> Iterator[str]:
    """Start a private PostgreSQL 16 instance with no TCP listener."""
    pg16 = Path("/usr/lib/postgresql/16/bin")
    if not (pg16 / "initdb").is_file():
        initializer = shutil.which("initdb")
        if initializer is None:
            raise RuntimeError("Install PostgreSQL 16 server binaries to run the benchmark.")
        pg16 = Path(initializer).resolve().parent
    version = subprocess.check_output([pg16 / "initdb", "--version"], text=True)
    if " 16." not in version:
        raise RuntimeError(f"Expected PostgreSQL 16, got {version.strip()}.")
    with TemporaryDirectory(prefix="kairos-m4-bench-") as directory:
        root = Path(directory)
        data = root / "data"
        subprocess.run(
            [pg16 / "initdb", "-D", data, "-A", "trust", "--no-locale", "-E", "UTF8", "-U", "m4"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        pg_ctl = pg16 / "pg_ctl"
        subprocess.run(
            [
                pg_ctl,
                "-D",
                data,
                "-l",
                root / "pg.log",
                "-w",
                "start",
                "-o",
                f"-k {root} -c listen_addresses= -c unix_socket_permissions=0700 -c shared_buffers=32MB",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        try:
            dsn = f"postgresql://m4@/postgres?host={root}"
            subprocess.run(
                [sys.executable, "-m", "alembic", "upgrade", "head"],
                check=True,
                env={**os.environ, "KAIROS_PG_DSN": dsn},
                stdout=subprocess.DEVNULL,
                cwd=Path(__file__).resolve().parents[1],
            )
            yield dsn
        finally:
            subprocess.run(
                [pg_ctl, "-D", data, "-m", "fast", "-w", "stop"],
                check=True,
                stdout=subprocess.DEVNULL,
            )


class Model:
    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()

    async def chat_completion(
        self, model_key: str, messages: list[ChatMessage], **_overrides: Any
    ) -> LLMResult:
        self.calls[model_key] += 1
        if model_key == "gate":
            content = '{"speak":true,"react_intents":[],"reason":"回放需要回复"}'
        elif model_key == "chat":
            count = self.calls[model_key]
            content = f"讨论进度编号 {count}。<|act:note:等群友发图后继续看构图|>"
        elif "离开当前纪元" in messages[0].content:
            self.calls["l4a"] += 1
            content = '{"facts":[]}'
        elif "verdicts" in messages[0].content:
            content = '{"verdicts":[]}'
        else:
            self.calls["summary"] += 1
            content = "聊天摘要：群友讨论摄影和构图，准备补发作品。"
        return LLMResult(
            content=content,
            model=model_key,
            latency_ms=0,
            prompt_tokens=None,
            completion_tokens=None,
        )


class Sender:
    def __init__(self) -> None:
        self.ids = count(_MESSAGES + 1)

    async def send_group_msg(
        self, self_id: int, group_id: int, text: str, reply_to_msg_id: str | None = None
    ) -> str:
        if "<|act:" in text:
            raise RuntimeError("A private action appeared in a benchmark reply")
        return str(next(self.ids))


def _discard_event(*_args: object) -> None:
    raise structlog.DropEvent


def rss_bytes() -> int:
    with Path("/proc/self/status").open() as status:
        for line in status:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    raise RuntimeError("VmRSS is missing from /proc/self/status")


async def _seed_tree(store: PgStore, bot_id: str, group: int) -> None:
    fields: dict[str, Any] = {"bot_id": bot_id, "scope_type": "group", "scope_group_id": group}
    root = await store.save_memory_node(MemoryTreeNode(**fields, title="群记忆", node_type="root"))
    topic = await store.save_memory_node(MemoryTreeNode(**fields, title="摄影", node_type="topic"))
    fact = await store.save_memory_node(
        MemoryTreeNode(
            **fields,
            title="摄影",
            node_type="leaf",
            summary_text="群友讨论摄影构图。",
            cue_terms=["摄影", "构图"],
        )
    )
    assert root.id is not None and topic.id is not None and fact.id is not None
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=root.id, child_id=topic.id)
    )
    await store.save_memory_edge(
        MemoryTreeEdge(bot_id=bot_id, parent_id=topic.id, child_id=fact.id)
    )


def _benchmark_profile(dsn: str) -> BotProfile:
    template = Path(__file__).resolve().parents[1] / "config" / "global.example.yaml"
    config = yaml.safe_load(template.read_text(encoding="utf-8"))
    config["postgres"]["dsn"] = dsn
    config["onebot_ws"]["access_token"] = None
    for model in config["llm_models"].values():
        model["api_key"] = "benchmark"
    base = load_bot_profile(GlobalConfig.model_validate(config))
    return base.model_copy(
        update={
            "nickname": "压测 Bot",
            "persona_prompt": "你是喜欢摄影的群友，简短回复。",
            "allowed_groups": list(range(1, _GROUPS_PER_BOT + 1)),
            "gate": base.gate.model_copy(update={"enabled": True}),
            "gate_model_key": "gate",
            "chat_model_key": "chat",
            "worker_model_key": "worker",
            "memory": base.memory.model_copy(
                update={"enabled": True, "dreaming_mode": "off", "warm_trigger_messages": 3}
            ),
            "compaction": base.compaction.model_copy(update={"enabled": True}),
            "coalesce": base.coalesce.model_copy(
                update={
                    "calm_quiet_seconds": 0.02,
                    "active_quiet_seconds": 0.02,
                    "burst_quiet_seconds": 0.02,
                    "calm_max_batch": 20,
                    "active_max_batch": 20,
                    "burst_max_batch": 20,
                }
            ),
        }
    )


async def exercise(dsn: str) -> tuple[int, dict[str, Any]]:
    base = _benchmark_profile(dsn)
    profiles = [
        base.model_copy(deep=True, update={"bot_id": f"bench-{index}", "self_id": 10_000 + index})
        for index in range(_BOTS)
    ]
    store = PgStore(PostgresConfig(dsn=dsn, pool_min_size=2, pool_max_size=8))
    await store.connect()
    model = Model()
    logs, traces = LogRingBuffer(), PipelineTraceStore()
    structlog.configure(
        processors=[TimeStamper(fmt="iso"), logs.processor, _discard_event],
        wrapper_class=structlog.make_filtering_bound_logger(20),
    )
    audit = AuditLogger(store)
    manager = MultiBotManager(
        profiles,
        store,
        model,
        Sender(),
        audit,
        summary_store=store,
        memory_store=store,
        trace_store=traces,
    )
    try:
        groups = [(profile, group) for profile in profiles for group in profile.allowed_groups]
        for profile, group in groups:
            await _seed_tree(store, profile.bot_id, group)

        messages = count(1)

        async def batch(profile: BotProfile, group_id: int, round_number: int) -> None:
            timestamp = datetime.now(UTC)
            for index in range(_BATCH):
                msg_id = str(next(messages))
                await manager.handle_group_event(
                    RawGroupEvent(
                        self_id=profile.self_id,
                        group_id=group_id,
                        msg_id=msg_id,
                        sender_qq=42_000 + index,
                        sender_nickname=f"群友{index}",
                        sender_card="",
                        segments=[],
                        timestamp=timestamp,
                        raw_message=f"第 {round_number} 轮第 {index} 条，讨论摄影、构图和作品。",
                    )
                )

        for round_number in range(_ROUNDS):
            await asyncio.gather(
                *(batch(profile, group, round_number) for profile, group in groups)
            )
            await asyncio.sleep(0.07)
        async with asyncio.timeout(30):
            while True:
                sessions = [
                    session
                    for runtime in manager.runtimes.values()
                    for session in runtime.sessions.values()
                ]
                rows = await store._connected_pool().fetchrow("""
                    SELECT (SELECT count(*) FROM group_messages WHERE NOT is_bot) AS arrivals,
                           (SELECT count(*) FROM context_summaries WHERE summary_text <> '') AS epochs,
                           (SELECT count(*) FROM memory_scratchpad WHERE origin = 'l2_note') AS notes,
                           (SELECT count(*) FROM memory_scratchpad WHERE origin = 'm2_recalled') AS recalled
                    """)
                if (
                    len(sessions) == len(groups)
                    and rows["arrivals"] == _MESSAGES
                    and rows["epochs"] >= len(groups)
                    and rows["notes"] >= len(groups)
                    and rows["recalled"] >= len(groups)
                    and model.calls["l4a"] >= len(groups)
                ):
                    break
                await asyncio.sleep(0.05)
        await audit.drain()
        gc.collect()
        sample = rss_bytes()
        metrics = dict(rows)
        metrics.update(
            groups=len(sessions),
            max_buffer=max(len(session.buffer) for session in sessions),
            gate_calls=model.calls["gate"],
            replies=model.calls["chat"],
            l4a=model.calls["l4a"],
            bounded_traces=len(traces._ring.snapshots()),
            bounded_logs=len(logs.recent(limit=500)),
        )
        return sample, metrics
    finally:
        await manager.shutdown()
        await audit.drain()
        await store.close()


def main() -> int:
    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(40))
    try:
        start = rss_bytes()
        with disposable_database() as dsn:
            steady, counts = uvloop.run(exercise(dsn))
    except (OSError, RuntimeError, TimeoutError, subprocess.CalledProcessError) as exc:
        print(f"Memory benchmark failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(f"Startup RSS: {start / _MB:.2f} MB")
    print(f"Steady RSS: {steady / _MB:.2f} MB (limit < {_RSS_LIMIT / _MB:.0f} MB)")
    print(
        f"{_BOTS} bots, {counts['groups']} groups, {counts['arrivals']} arrivals, "
        f"{counts['gate_calls']} gate calls, {counts['replies']} replies"
    )
    print(
        f"{counts['epochs']} Epoch summaries, {counts['l4a']} L4-a calls, "
        f"{counts['recalled']} M2 slices, {counts['notes']} L2 notes, "
        f"max buffer {counts['max_buffer']}, {counts['bounded_traces']} traces, "
        f"{counts['bounded_logs']} log entries"
    )
    return int(steady >= _RSS_LIMIT)


if __name__ == "__main__":
    raise SystemExit(main())
