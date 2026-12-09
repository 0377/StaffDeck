"""MCP 子工具的服务器使用关系投影；仅供宿主目录与执行器调用。

公开绑定以具体 tool 为单位，MCPServer 是连接配置而非可独立绑定的员工资源。
只把当前子工具的有效使用关系投影到它所属的连接，不新增服务器绑定，
不授予其他子工具、服务器管理权或业务权限；每次调用重新读取绑定和启用状态。
"""
from dataclasses import replace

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


def server_ref_for_tool(db, tenant_id, tool, *, agent):
    """取得当前工具对应的服务器引用；身份不符或停用时在传输前拒绝。"""
    server = db.get(MCPServer, tool.mcp_server_id) if tool.mcp_server_id else None
    if (tool.tool_type != "mcp" or tool.tenant_id != tenant_id or not tool.enabled
            or server is None or server.tenant_id != tenant_id or not server.enabled
            or agent is not None and agent.tenant_id != tenant_id):
        raise ModuleSdkError("MCP 工具或服务器已停用、缺失或身份不匹配", code="RESOURCE_UNAVAILABLE")
    ref = projection.live_resource_ref(db, tenant_id, "mcp_server", server, agent=agent)
    child = projection.live_resource_ref(db, tenant_id, "tool", tool, agent=agent)
    attrs = child.attributes
    # 显式服务器绑定若存在则继续由原授权处理；只补齐公开模型缺少的连接使用关系。
    if ref.attributes.get("binding_status") is None and (
            attrs.get("binding_status") == "active"
            and (attrs.get("private_to_agent") or attrs.get("open_gallery"))
            or attrs.get("open_gallery") and attrs.get("agent_is_overall")):
        return replace(ref, attributes={**ref.attributes,
            "binding_status": "active", "private_to_agent": True,
            "via_bound_tool_id": tool.id})
    return ref
