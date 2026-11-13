"""HTTP MCP negotiation must propagate the selected version and close opted-in sessions."""
import json

import httpx
import pytest
from app.tools.mcp_client import MCPClientError, _HttpSession


@pytest.mark.parametrize("close_session", [True, False])
def test_http_negotiated_version_is_sent_on_requests_notifications_and_close(close_session):
    requests = []

    def respond(request):
        requests.append(request)
        if request.method == "DELETE":
            return httpx.Response(204)
        payload = json.loads(request.content)
        if payload["method"] == "initialize":
            assert payload["params"]["protocolVersion"] == "2025-06-18"
            return httpx.Response(200, headers={"Mcp-Session-Id": "session"}, json={
                "jsonrpc": "2.0", "id": payload["id"],
                "result": {"protocolVersion": "2025-03-26", "capabilities": {}},
            })
        if "id" not in payload:
            return httpx.Response(202)
        return httpx.Response(200, json={
            "jsonrpc": "2.0", "id": payload["id"], "result": {"tools": []},
        })

    session = _HttpSession({
        "url": "https://mcp.example.test/mcp", "protocol_version": "2025-06-18",
        "close_session": close_session,
    }, timeout_seconds=1)
    session._client = httpx.Client(transport=httpx.MockTransport(respond))
    with session._client:
        session._initialize()
        session._request("tools/list", {})
        session.__exit__()

    assert requests[0].headers.get("MCP-Protocol-Version") is None
    for request in requests[1:]:
        assert request.headers["MCP-Protocol-Version"] == "2025-03-26"
        assert request.headers["Mcp-Session-Id"] == "session"
    assert any(request.method == "DELETE" for request in requests) is close_session


def test_http_rejects_unrecognized_negotiated_version():
    def respond(request):
        payload = json.loads(request.content)
        return httpx.Response(200, json={
            "jsonrpc": "2.0", "id": payload["id"],
            "result": {"protocolVersion": "unknown", "capabilities": {}},
        })

    session = _HttpSession({
        "url": "https://mcp.example.test/mcp", "protocol_version": "2025-06-18",
    }, timeout_seconds=1)
    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        session._client = client
        with pytest.raises(MCPClientError, match="协议版本"):
            session._initialize()
