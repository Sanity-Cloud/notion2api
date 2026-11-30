"""Regression: every scoped MCP history read must carry the selected account."""
import asyncio
import pytest
from app import mcp_server

@pytest.mark.parametrize("account_index", [0, 1])
@pytest.mark.parametrize(
    ("action", "extra", "endpoint"),
    [
        ("list_threads", {"limit": 3}, "/v1/chat-history/threads"),
        ("get_thread", {"thread_id": "known-thread"}, "/v1/chat-history/threads/known-thread"),
        ("search", {"query": "unique-sentinel"}, "/v1/chat-history/search"),
        ("model_stats", {}, "/v1/chat-history/model-stats"),
        ("export_markdown", {"thread_id": "known-thread"}, "/v1/chat-history/threads/known-thread/markdown"),
    ],
)
def test_mcp_chat_history_forwards_selected_account(monkeypatch, account_index, action, extra, endpoint):
    observed = []

    async def fake_get(self, path, params=None):
        observed.append((path, params))
        if path == "/v1/notion/accounts":
            return {
                "ok": True,
                "status_code": 200,
                "workspace_key": "stcloud-sterncounty",
                "accounts": [
                    {"profile_name": "scoped-math", "workspace_key": "stcloud-sterncounty"},
                    {"profile_name": "scoped-dev", "workspace_key": "stcloud-sterncounty"},
                ],
            }
        return {"ok": True, "status_code": 200, "threads": [], "results": []}

    async def fake_get_text(self, path, params=None, *, max_chars=50000):
        observed.append((path, params))
        return {"ok": True, "status_code": 200, "text": "safe", "text_chars": 4, "truncated": False}

    monkeypatch.setattr(mcp_server.Notion2APIClient, "get", fake_get)
    monkeypatch.setattr(mcp_server.Notion2APIClient, "get_text", fake_get_text)
    server = mcp_server.create_server(
        base_url="http://example.test", api_key=None, timeout=1,
        host="127.0.0.1", port=8133, mcp_path="/mcp",
    )
    history_tool = next(
        tool.name for tool in asyncio.run(server.list_tools())
        if "chat_history" in tool.name
    )
    asyncio.run(server.call_tool(
        history_tool,
        {"action": action, "account_index": account_index, **extra},
    ))
    calls = [params for path, params in observed if path == endpoint]
    assert len(calls) == 1, f"Expected one backend GET for {endpoint}: {observed!r}"
    assert calls[0] is not None and calls[0].get("account_index") == account_index
