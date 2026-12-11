import json
from types import SimpleNamespace

import httpx
import pytest

from app.tools import kr_mcp_bridge
from app.tools.mcp_client import (
    MCPClientError,
    _HttpSession,
    _SseSession,
    _tool_result_envelope,
)
from app.tools.tool_executor import ToolExecutionPolicy, ToolExecutor


@pytest.mark.parametrize("session_type", [_HttpSession, _SseSession])
def test_failed_mcp_request_identifies_endpoint_without_credentials(session_type):
    url = "https://fake-user:fake-password@mcp.example.test/messages?token=fake-token#fake-fragment"
    session = session_type({"url": url}, timeout_seconds=1)
    if session_type is _SseSession:
        session._message_url = url
    with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(401))) as client:
        session._client = client
        with pytest.raises(MCPClientError) as error:
            session._request("tools/list", {})
    message = str(error.value)
    assert "401" in message and "https://mcp.example.test/messages" in message
    assert all(secret not in message for secret in ("fake-user", "fake-password", "fake-token", "fake-fragment"))


@pytest.mark.parametrize(
    "receipt_case",
    ["declared", "missing", "bad_code", "bad_message", "unconfirmed", "wrong_state", "text_only"],
)
def test_trusted_tool_write_rejection_follows_public_receipt(monkeypatch, receipt_case):
    """通过真实 MCP 结果解包验证公开回执，文本和不完整回执保留未知状态。"""
    tool = SimpleNamespace(name="fixture_write", config_json={}, mcp_server_id="fde")
    executor = ToolExecutor.__new__(ToolExecutor)
    executor.db = None
    config = {"transport": "streamable_http", "url": "https://fixture.invalid/mcp/fde"}
    monkeypatch.setattr(executor, "_resolve_mcp_config", lambda _: (config, tool.name))
    monkeypatch.setattr(executor, "_execution_policy", lambda *a, **kw: ToolExecutionPolicy(10))
    monkeypatch.setattr(kr_mcp_bridge, "delegated_config", lambda *a: config)
    failure = {
        "code": "KR_MCP_FIXTURE_DENIED",
        "message": "示例操作已拒绝。",
        "writeOutcome": "NOT_APPLIED",
    }
    upstream = {"code": "3210123456", "state": "REJECTED", "publicFailure": failure}
    mutations = {
        "missing": (upstream, "publicFailure", None),
        "bad_code": (failure, "code", "KR_MCP_BAD CODE"),
        "bad_message": (failure, "message", "PRIVATE_DETAIL\n注入"),
        "unconfirmed": (failure, "writeOutcome", "UNKNOWN"),
        "wrong_state": (upstream, "state", "ERROR"),
    }
    if receipt_case in mutations:
        target, key, value = mutations[receipt_case]
        target[key] = value

    def transport(*args, **kwargs):
        if receipt_case == "text_only":
            response = {"content": [{"type": "text", "text": json.dumps(upstream)}]}
        else:
            response = {
                "structuredContent": upstream,
                "content": [{"type": "text", "text": "PRIVATE_REPLY"}],
            }
        return _tool_result_envelope({"isError": True, **response})["data"]

    monkeypatch.setattr("app.tools.tool_executor.execute_mcp_tool", transport)
    result = executor._execute_mcp_tool(tool, {})
    assert not result.success
    if receipt_case == "declared":
        assert result.error.code == failure["code"]
        assert result.error.message == failure["message"]
        assert result.mcp_metadata == {"kr_mcp_no_write": True}
    else:
        assert result.error.code == "KR_MCP_EXECUTION_ERROR"
        assert result.mcp_metadata == {}
    assert "PRIVATE_" not in result.error.message
