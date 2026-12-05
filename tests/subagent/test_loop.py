import asyncio
from unittest.mock import Mock

from kairos.models import LLMResult, MessageImage, ToolCall
from kairos.protocols import LLMClient
from kairos.subagent.loop import PiStyleAgentLoop
from kairos.subagent.types import SubAgentToolOutput, SubAgentToolSpec


def completion(*tools: str, content: str = "") -> LLMResult:
    return LLMResult(
        content=content,
        model="test",
        latency_ms=2,
        prompt_tokens=10,
        completion_tokens=4,
        tool_calls=[ToolCall(id=name, name=name, arguments={}) for name in tools],
    )


async def test_loop_tool_results_and_vision_use_normal_user_turns() -> None:
    llm = Mock(spec=LLMClient)
    llm.chat_completion.side_effect = [completion("inspect"), completion("finish")]
    attachment = MessageImage("image", label="test")

    async def inspect() -> SubAgentToolOutput:
        return SubAgentToolOutput("Inspect this", (attachment,))

    async def finish() -> SubAgentToolOutput:
        return SubAgentToolOutput("finished", stop=True, deliverable={"sources": ["example"]})

    tools = [
        SubAgentToolSpec("inspect", "", {}, inspect),
        SubAgentToolSpec("finish", "", {}, finish),
    ]
    loop = PiStyleAgentLoop(llm, "slot", max_turns=2, timeout_seconds=2)
    result = await loop.run("system", "user request", tools)
    assert result.summary == "finished" and result.payload == {"sources": ["example"]}
    assert [step.stage for step in result.steps] == [
        "subagent_llm",
        "subagent_tool",
        "subagent_llm",
        "subagent_tool",
    ]
    followup = llm.chat_completion.await_args.args[1]
    assert [message.role for message in followup] == ["system", "user", "assistant", "user"]
    assert '<tool_result name="inspect">' in followup[-1].content
    assert followup[-1].images == (attachment,)
    assert [tool.name for tool in llm.chat_completion.await_args.kwargs["tools"]] == [
        "inspect",
        "finish",
    ]
    assert result.steps[0].detail["prompt_tokens"] == 10


async def test_loop_turn_wall_clock_and_tool_limits() -> None:
    llm = Mock(spec=LLMClient)
    llm.chat_completion.return_value = completion("slow")

    async def wait() -> SubAgentToolOutput:
        await asyncio.Event().wait()
        return SubAgentToolOutput("unreachable")

    tools = [SubAgentToolSpec("slow", "", {}, wait)]
    loop = PiStyleAgentLoop(
        llm, "slot", max_turns=2, timeout_seconds=2, per_tool_timeout_seconds=0.01
    )
    result = await loop.run("system", "request", tools)
    assert result.error_type == "max_turns"
    assert llm.chat_completion.await_count == 2
    assert result.steps[-1].detail["error_type"] == "TimeoutError"
    llm.chat_completion.side_effect = lambda *_args, **_kwargs: completion("slow")
    loop = PiStyleAgentLoop(llm, "slot", max_turns=2, timeout_seconds=0.01)
    assert (await loop.run("system", "request", tools)).error_type == "TimeoutError"
