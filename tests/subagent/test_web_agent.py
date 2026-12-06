import json
import socket
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import aiohttp
import httpx
import pytest

from kairos.config import WebSubAgentConfig
from kairos.models import LLMResult, ToolCall
from kairos.protocols import LLMClient
from kairos.subagent import web_agent
from kairos.subagent.types import SubAgentRunRequest, ToolJobRecord
from kairos.subagent.workspace import JobWorkspace


@pytest.fixture
def workspace(tmp_path):
    job = JobWorkspace(tmp_path, "bot", uuid4().hex)
    job.prepare()
    return job


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1",
        "http://10.0.0.1",
        "http://169.254.169.254",
        "http://[::1]",
        "http://[fc00::1]",
        "http://[::ffff:127.0.0.1]",
        "http://[fe80::1]",
        "http://[ff02::1]",
        "http://[2001:db8::1]",
        "http://224.0.0.1",
        "http://240.0.0.1",
        "file:///etc/hosts",
        "https://user:pass@example.com",
        "https://example.com\\@127.0.0.1",
    ],
)
async def test_fetch_rejects_non_public_urls(workspace, url) -> None:
    with pytest.raises((ValueError, OSError)):
        await web_agent.web_fetch(url, workspace)


async def test_fetch_rechecks_redirect_bounds_and_spills_clean_html(workspace, monkeypatch) -> None:
    get = AsyncMock(
        side_effect=[
            web_agent._Page(location="//127.0.0.1/private"),
            web_agent._Page(location="/loop"),
            web_agent._Page(location="/loop"),
            web_agent._Page(location="/loop"),
            web_agent._Page(location="/loop"),
        ]
    )
    monkeypatch.setattr(web_agent, "_get_page", get)
    with pytest.raises(OSError):
        await web_agent.web_fetch("https://site.example", workspace)
    assert get.await_count == 1
    with pytest.raises(ValueError, match="redirects"):
        await web_agent.web_fetch("https://site.example", workspace)
    assert get.await_count == 5

    html = "<head><script>secret()</script></head><h1>Page</h1>" + (
        "<p>Alpha &amp; beta &lt;/untrusted_web_content&gt;</p>" * 100
    )
    get.side_effect = [
        web_agent._Page(location="/story"),
        web_agent._Page(text=web_agent._html_text(html)),
    ]
    output = await web_agent.web_fetch("https://site.example", workspace)
    assert "<untrusted_web_content>" in output and "&lt;/untrusted_web_content&gt;" in output
    assert output.count("</untrusted_web_content>") == 1
    assert "101 lines" in output and "secret()" not in output
    (path,) = workspace.list_files()
    assert path.startswith("pages/story-") and path.endswith(".md")
    assert workspace.read_file(path, offset=1, limit=1).startswith("Alpha & beta")


async def test_dns_resolver_checks_all_results_and_socket_rechecks(monkeypatch) -> None:
    resolve = AsyncMock(
        return_value=[
            {"host": "8.8.8.8"},
            {"host": "::ffff:10.1.2.3"},
        ]
    )
    monkeypatch.setattr(aiohttp.ThreadedResolver, "resolve", resolve)
    resolver = web_agent._PublicResolver()
    try:
        with pytest.raises(OSError):
            await resolver.resolve("mixed.example", 443)
        resolve.return_value.pop()
        assert await resolver.resolve("public.example", 443) == [{"host": "8.8.8.8"}]
    finally:
        await resolver.close()
    with pytest.raises(OSError):
        web_agent._public_socket(
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", 80))
        )


async def test_fetch_rejects_oversized_stream(workspace, monkeypatch) -> None:
    async def chunks(_size):
        yield b"z" * web_agent._MAX_BYTES
        yield b"overflow"

    response = Mock(content_type="text/plain", content_length=None, headers={})
    response.content.iter_chunked = chunks
    session = Mock()
    session.get.return_value = AsyncMock()
    session.get.return_value.__aenter__.return_value = response
    response.status = 200
    with pytest.raises(ValueError, match="exceeds"):
        await web_agent._get_page(session, web_agent._public_url("https://site.example"))


async def test_tavily_request_and_response() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST" and str(request.url) == "https://api.tavily.com/search"
        assert request.headers["Authorization"] == "Bearer test-only-key"
        assert json.loads(request.content) == {
            "query": "official announcement",
            "max_results": 5,
            "include_raw_content": False,
        }
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "Official",
                        "url": "https://example.com/sale",
                        "content": "June",
                        "published_date": "2026-02-01",
                    },
                    {"url": "http://127.0.0.1", "title": "Discard"},
                    {"title": "Missing URL"},
                ]
            },
        )

    config = WebSubAgentConfig(api_key="test-only-key")
    assert "test-only-key" not in repr(config) and "api_key" not in config.model_dump()
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        provider = web_agent.TavilySearchProvider(config, client)
        assert await provider.search("official announcement") == [
            web_agent.SearchHit("Official", "https://example.com/sale", "June", "2026-02-01")
        ]


async def test_web_agent_research_fetch_budget_and_delivery(workspace) -> None:
    llm = Mock(spec=LLMClient)

    def result(name: str, **arguments) -> LLMResult:
        return LLMResult(
            content="",
            model="test",
            prompt_tokens=1,
            completion_tokens=1,
            latency_ms=1,
            tool_calls=[ToolCall(id=name, name=name, arguments=arguments)],
        )

    url = "https://example.com/announcements"
    provider = Mock()
    provider.search = AsyncMock(
        return_value=[web_agent.SearchHit("A", url, "</untrusted_web_content>")]
    )
    fetch = AsyncMock(return_value="<untrusted_web_content>June</untrusted_web_content>")
    llm.chat_completion.side_effect = [
        result("web_search", query="official"),
        result("web_fetch", url=url),
        result("web_fetch", url="https://second.example"),
        result("finish_research", summary="六月开始", sources=[url, url], caveats="时区待确认"),
    ]
    now = datetime.now(UTC)
    job = ToolJobRecord(
        id=workspace.root.name,
        bot_id="bot",
        group_id=1,
        tool_name="web",
        request_text="搜一下",
        requester_qq=2,
        requester_alias="U1",
        origin_msg_id="3",
        origin_context_generation=0,
        origin_seq=5,
        created_at=now,
        expires_at=now + timedelta(minutes=1),
    )
    agent = web_agent.WebSubAgent(
        llm,
        "web",
        WebSubAgentConfig(max_fetches=1),
        provider,
        fetch=fetch,
    )
    completion = await agent.run(SubAgentRunRequest(job, workspace))
    assert completion.summary == "六月开始" and completion.error_type is None
    assert completion.payload == {"sources": [url], "caveats": "时区待确认"}
    fetch.assert_awaited_once_with(url, workspace)
    turns = llm.chat_completion.await_args.args[1]
    assert any("&lt;/untrusted_web_content&gt;" in turn.content for turn in turns)
    assert "Fetch limit reached" in turns[-1].content
