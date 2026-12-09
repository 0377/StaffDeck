"""MCP 子工具的服务器使用关系投影；仅供宿主目录与执行器调用。

公开绑定以具体 tool 为单位，MCPServer 是连接配置而非可独立绑定的员工资源。
只把当前子工具的有效使用关系投影到它所属的连接，不新增服务器绑定，
不授予其他子工具、服务器管理权或业务权限；每次调用重新读取绑定和启用状态。
"""
from app.db.models import MCPServer
from app.tools.kr_mcp_bridge import is_fde_connection
from staffdeck_harness.composition import projection
from staffdeck_harness.contracts.errors import ModuleSdkError


def is_fde_receipt_read(db, tool):
    """收货相关查询读取当前中台事实，避免按 HTTP POST 归类后复用旧结果。"""
    config = tool.config_json or {}
    name = str(config.get("tool") or config.get("tool_name") or "").strip()
    if not tool.mcp_server_id or name not in {"purchase_receipt_get", "purchase_order_search", "business_choices"}:
        return False
    server = db.get(MCPServer, tool.mcp_server_id)
    # 服务类型和地址以已登记的连接为准，工具配置里的地址不参与判断。
    return (server is not None and (server.transport or "streamable_http") == "streamable_http"
            and is_fde_connection({"url": server.url}))


def server_ref_for_tool(db, tenant_id, tool, *, agent, user_id=None, tool_ref=None):
    """统一投影个人 OAuth 和 KR 企微委托使用的连接权限。"""
    server = db.get(MCPServer, tool.mcp_server_id) if tool.mcp_server_id else None
    if (tool.tool_type != "mcp" or tool.tenant_id != tenant_id or not tool.enabled
            or server is None or server.tenant_id != tenant_id or not server.enabled
            or agent is not None and agent.tenant_id != tenant_id):
        raise ModuleSdkError("MCP 工具或服务器已停用、缺失或身份不匹配", code="RESOURCE_UNAVAILABLE")
    if tool_ref is None:
        tool_ref = projection.live_resource_ref(db, tenant_id, "tool", tool, agent=agent)
    fde_connection = is_fde_connection({"url": server.url})
    # KR 仅使用已核验的企微委托，其他连接可按个人 OAuth 或既有共享绑定访问。
    return projection.related_mcp_server_ref(
        db, tenant_id, server, tool, tool_ref, agent=agent,
        user_id=None if fde_connection else user_id, allow_bound_child=True,
    )
