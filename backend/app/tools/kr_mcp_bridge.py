"""企微可信入站到 KR MCP 短期委托；由 StaffDeck 服务端加载，不作为数字人工具。

来源证明仅在渠道处理器接受消息时生成，并绑定到确切用户消息。业务调用每次
重读渠道、身份映射和入站事件，随后由 KR 重新解析企微用户和校验业务权限。
本模块不保存业务令牌，不根据 StaffDeck 管理员身份推断中台用户。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
from pathlib import Path
import re
import time
from urllib.parse import urlsplit

LOG = logging.getLogger(__name__)
ORIGIN_KEY = "_kr_mcp_origin_v1"
CONFIG_PATH = "/run/secrets/kr-mcp-bridge.json"


class BridgeError(RuntimeError):
    """仅携带可向用户公开的错误，不包含 HTTP 正文、令牌或异常原文。"""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


# 中台错误只经过有限的公开分类，原始文本可能含内部 URL、身份或单据数据。
_PUBLIC_TOOL_ERRORS = {
    "LEDGER_FILE_INVALID": ("KR_MCP_LEDGER_FILE_INVALID", "未导入。请核对报销月份、工作表格式、项目编号和金额，再上传不超过 5 MB 的 Excel。"),
    "LEDGER_CHANGED": ("KR_MCP_LEDGER_CHANGED", "报销文件或月表版本已变化，请查询当前月份并重新预览。"),
    "PERMISSION_DENIED": ("KR_MCP_PERMISSION_DENIED", "当前账号没有此操作权限，请联系管理员核对角色和数据范围。"),
    "TOOL_PERMISSION_DENIED": ("KR_MCP_TOOL_PERMISSION_DENIED", "当前工具集未授权执行此操作，请联系管理员核对工具授权。"),
    "AUTHORIZATION_INVALID": ("KR_MCP_AUTHORIZATION_INVALID", "工具授权无效或已过期，请从企业微信重新发起请求。"),
    "ACCOUNT_LINK_REQUIRED": ("KR_MCP_ACCOUNT_LINK_REQUIRED", "请先完成当前企业微信本人账号绑定。"),
    "INVALID_ARGUMENTS": ("KR_MCP_INVALID_ARGUMENTS", "工具参数不正确，请核对必填项和字段格式。"),
    "RECORD_UNAVAILABLE": ("KR_MCP_RECORD_UNAVAILABLE", "当前条件下无法读取目标记录，请核对所选记录。"),
    "VERSION_CONFLICT": ("KR_MCP_VERSION_CONFLICT", "档案版本已变化，请查询并以服务端当前版本为准，核对差异后重新确认。"),
    "SUPPLIER_REFERENCED": ("KR_MCP_SUPPLIER_REFERENCED", "供应商存在业务引用、收款资料或待处理的历史银行资料，无法删除。请保留档案并核对引用。"),
    "SUBMISSION_INVALID": ("KR_MCP_SUBMISSION_INVALID", "申报校验失败，请核对明细、模板及附件，补齐后重新预览。"),
    "PAYEE_ROUTING_REQUIRED": ("KR_MCP_PAYEE_ROUTING_REQUIRED", "收款账户缺少联行号，请联系维护人员补录后重新选择。"),
    "RATE_LIMITED": ("KR_MCP_RATE_LIMITED", "操作过于频繁，请先核对原请求状态。"),
    "SERVICE_UNAVAILABLE": ("KR_MCP_SERVICE_UNAVAILABLE", "业务工具服务暂不可用，请先核对原请求状态。"),
    "CONFIRMATION_REQUIRED": ("KR_MCP_CONFIRMATION_REQUIRED", "请先查看预览，再由本人明确确认提交。"),
    "APPROVAL_TEMPLATE_CHANGED": ("KR_MCP_APPROVAL_TEMPLATE_CHANGED", "审批模板已变化，请读取当前表单，保存原草稿后重新预览并确认。"),
    "APPROVAL_TEMPLATE_UNAVAILABLE": ("KR_MCP_APPROVAL_TEMPLATE_UNAVAILABLE", "当前环境的审批模板未就绪，请联系管理员核对企业微信配置。"),
    "APPROVAL_FORM_UNAVAILABLE": ("KR_MCP_APPROVAL_FORM_UNAVAILABLE", "当前账号暂无可用申报类型，请核对申报权限及当前环境的审批模板。"),
    "QUERY_UNSUPPORTED": ("KR_MCP_QUERY_UNSUPPORTED", "当前经营查询写法不受支持，请核对可用主题、字段和条件后重试。"),
    "QUERY_TIMEOUT": ("KR_MCP_QUERY_TIMEOUT", "经营查询超时，请缩短统计时间或选择具体项目后重试。"),
    "QUERY_UNAVAILABLE": ("KR_MCP_QUERY_UNAVAILABLE", "经营查询暂未返回结果，请核对条件和聚合口径后重试。"),
    "SOURCING_UNAVAILABLE": ("KR_MCP_SOURCING_UNAVAILABLE", "公开寻源暂不可用，可以重试这一项或手工登记已核实的报价。"),
    "SOURCING_NOT_CONFIGURED": ("KR_MCP_SOURCING_NOT_CONFIGURED", "公开寻源服务尚未配置，可以先手工登记已核实的报价。"),
}
_LEGACY_TOOL_ERROR_TYPES = {
    # 不回显包含工作表名、单元格内容或人员信息的原始错误。
    "1030065001": "LEDGER_FILE_INVALID",
    "1030065002": "LEDGER_FILE_INVALID",
    "1030065003": "LEDGER_CHANGED",
    "1030065004": "LEDGER_CHANGED",
    "400": "INVALID_ARGUMENTS",
    "401": "AUTHORIZATION_INVALID",
    "403": "PERMISSION_DENIED",
    "404": "RECORD_UNAVAILABLE",
    "429": "RATE_LIMITED",
    # 申报权限拒绝及模板状态在旧版中台也有稳定业务码，可独立于分类字段识别。
    "1030030001": "PERMISSION_DENIED",
    "1030030002": "SUBMISSION_INVALID",
    "1030030006": "APPROVAL_TEMPLATE_CHANGED",
    "1030030007": "APPROVAL_TEMPLATE_UNAVAILABLE",
    "1030040000": "SERVICE_UNAVAILABLE",
    "1030040001": "AUTHORIZATION_INVALID",
    "1030040002": "INVALID_ARGUMENTS",
    "1030040004": "ACCOUNT_LINK_REQUIRED",
    "1030040006": "CONFIRMATION_REQUIRED",
    "1030040007": "APPROVAL_FORM_UNAVAILABLE",
    "1030046000": "QUERY_UNSUPPORTED",
    "1030046001": "QUERY_TIMEOUT",
    "1030046002": "QUERY_UNAVAILABLE",
    "1030040008": "SOURCING_UNAVAILABLE",
    "1030040009": "SOURCING_NOT_CONFIGURED",
    # ERP 采购付款业务拒绝（订单已取消/版本变化、前置事实未就绪）与企微付款模板未就绪，
    # 旧版中台只回传数值业务码时同样识别为明确公开类型，不再兜底为通用执行错误（bug#7479）。
    "1030016004": "RECORD_UNAVAILABLE",
    "1030016005": "RECORD_UNAVAILABLE",
    "1030016007": "PAYEE_ROUTING_REQUIRED",
    "1030020005": "RECORD_UNAVAILABLE",
    # 正式 ERP 主数据服务已有稳定拒绝码，旧中台只返数值码时也能识别。
    "1030320002": "VERSION_CONFLICT",
    "1030320004": "SUPPLIER_REFERENCED",
    "1030330002": "VERSION_CONFLICT",
    "1053100001": "PERMISSION_DENIED",
    "1053100005": "PERMISSION_DENIED",
}

# 仅对受保护的产品更新拒绝公开产品档案可编辑字段。
_PRODUCT_VERSION_CODE = "1030330002"
_PRODUCT_EDITABLE_FIELDS = (
    "code", "name", "categoryId", "standard", "needAssetCode", "status", "remark", "expiryDay", "barCode",
)


def _product_version_message(content, message):
    if content.get("state") != "REJECTED":
        return message
    details = content.get("details")
    if not isinstance(details, dict):
        return message
    version = details.get("currentVersion")
    differences = details.get("differences")
    if type(version) is not int or version < 0 or not isinstance(differences, dict):
        return message
    # 逐字段校验并编码结构，避免把任意异常正文或新增字段带给模型。
    public = {}
    for field in _PRODUCT_EDITABLE_FIELDS:
        change = differences.get(field)
        if (isinstance(change, dict) and change.keys() == {"current", "requested"}
                and all(type(value) in (str, bool, int, type(None)) for value in change.values())):
            public[field] = change
    message = f"{message} 当前版本 {version}。"
    if public:
        message += "当前值与本次请求值 " + json.dumps(public, ensure_ascii=False)
    return message


def _supplier_reference_message(content, message):
    details = content.get("details")
    if content.get("state") != "REJECTED" or not isinstance(details, dict):
        return message
    if details.get("everReferenced") is True:
        message += " 档案已有历史引用。"
    # 仅展示中台按当前权限给出的非负计数，空字段表示该用途未公开。
    count_labels = {
        "supplyCount": ("未归档供货", "条"),
        "purchaseOrderCount": ("采购单", "张"),
        "paymentRequestCount": ("采购付款申请", "笔"),
    }
    visible = []
    for field, (label, unit) in count_labels.items():
        count = details.get(field)
        if type(count) is int and count >= 0:
            visible.append(f"{label} {count} {unit}")
    if visible:
        message += " 当前可查询的引用：" + "、".join(visible) + "。"
    return message


def is_fde_connection(connection):
    """只将中台业务端点识别为受保护连接，其他 MCP 继续用平台原处理。"""
    return urlsplit(str(connection.get("url") or "")).path.rstrip("/") == "/mcp/fde"


def public_mcp_failure(error):
    """还原中台业务拒绝和传输异常，工具在激活阶段未绑定仍由宿主单独判定。"""
    rejection = _declared_write_rejection(error)
    if rejection is not None:
        return rejection
    content = _mcp_failure_content(error)
    if isinstance(content, dict):
        upstream = content.get("code")
        upstream = str(upstream) if type(upstream) in (str, int) else ""
        declared = content.get("errorType")
        error_type = (declared if isinstance(declared, str) and declared in _PUBLIC_TOOL_ERRORS
                      else _LEGACY_TOOL_ERROR_TYPES.get(upstream))
        if error_type in _PUBLIC_TOOL_ERRORS:
            code, message = _PUBLIC_TOOL_ERRORS[error_type]
            if upstream == _PRODUCT_VERSION_CODE and error_type == "VERSION_CONFLICT":
                message = _product_version_message(content, message)
            if upstream == "1030320004" and error_type == "SUPPLIER_REFERENCED":
                message = _supplier_reference_message(content, message)
            return code, message
    response = getattr(error.__cause__, "response", None)
    status = getattr(response, "status_code", None)
    if status in (401, 403, 429):
        return _PUBLIC_TOOL_ERRORS[_LEGACY_TOOL_ERROR_TYPES[str(status)]]
    if type(status) is int and status >= 500:
        return _PUBLIC_TOOL_ERRORS["SERVICE_UNAVAILABLE"]
    return "KR_MCP_EXECUTION_ERROR", "业务工具未返回明确结果，请先核对原请求状态并联系维护人员。"


def _mcp_failure_content(error):
    content = getattr(error, "structured_content", None)
    if not isinstance(content, dict):
        raw = str(error)
        if raw.startswith("{") and len(raw) <= 8192:
            try:
                content = json.loads(raw)
            except (ValueError, RecursionError):
                content = None
    return content


def _declared_write_rejection(error) -> tuple[str, str] | None:
    """解析受信委托端点的公开回执，纯文本和传输异常无法声明未写入。"""
    content = getattr(error, "structured_content", None)
    if not isinstance(content, dict) or content.get("state") != "REJECTED":
        return None
    failure = content.get("publicFailure")
    if not isinstance(failure, dict) or failure.get("writeOutcome") != "NOT_APPLIED":
        return None
    code, message = failure.get("code"), failure.get("message")
    if not isinstance(code, str) or not re.fullmatch(r"KR_MCP_[A-Z][A-Z0-9_]{0,63}", code):
        return None
    if (not isinstance(message, str) or not message.strip()
            or len(message) > 500 or not message.isprintable()):
        return None
    return code, message


def confirmed_write_rejection(error):
    """识别提供方声明的未写入回执，同时兼容存量数值码。"""
    if _declared_write_rejection(error) is not None:
        return True
    content = getattr(error, "structured_content", None)
    if not isinstance(content, dict) or content.get("state") != "REJECTED":
        return False
    code = content.get("code")
    reason = _LEGACY_TOOL_ERROR_TYPES.get(str(code)) if type(code) in (str, int) else None
    return reason in {"VERSION_CONFLICT", "SUPPLIER_REFERENCED", "SUBMISSION_INVALID",
                      "LEDGER_FILE_INVALID", "LEDGER_CHANGED"}


def receipt_metadata(meta, *, protected, tool, data):
    """账本重试标志只由受保护的工具执行器产生，响应中的同名元数据不参与判断。"""
    safe = dict(meta) if isinstance(meta, dict) else {}
    safe.pop("kr_mcp_receipt", None)
    safe.pop("kr_mcp_no_write", None)
    if (protected and tool in {"product_update", "supplier_delete", "submission_submit"}
            and isinstance(data, dict) and data.get("code") == "OK" and data.get("state") == "SUCCEEDED"):
        safe["kr_mcp_receipt"] = True
    return safe


def _deny(message="缺少可信企微消息来源，请从企业微信重新发送本次请求。"):
    raise BridgeError("KR_MCP_TRUST_REQUIRED", message)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def load_config():
    """私密配置只由运维挂载；不读取模型参数或 MCP 工具自定义字段。"""
    path = Path(os.environ.get("KR_STAFFDECK_BRIDGE_CONFIG", CONFIG_PATH))
    if not path.exists():
        return None
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        required = ("clientId", "serviceSecret", "serverId", "mcpUrl", "contextUrl", "corpId")
        if value.get("version") != 1 or any(not value.get(k) for k in required):
            raise ValueError()
        if len(value["serviceSecret"]) < 32 or not re.fullmatch(r"ww[A-Za-z0-9]{1,62}", value["corpId"]):
            raise ValueError()
        if any(not isinstance(value.get(key), list) or not value[key]
               or any(not isinstance(entry, str) or not entry for entry in value[key])
               for key in ("bindingIds", "agentIds")):
            raise ValueError()
        routes = value.get("additionalRoutes", [])
        if not isinstance(routes, list) or any(
                not isinstance(route, dict) or route.keys() != {"agentId", "bindingId"}
                or not isinstance(route["agentId"], str) or not re.fullmatch(r"agent_[A-Za-z0-9_-]{1,128}", route["agentId"])
                or not isinstance(route["bindingId"], str) or not re.fullmatch(r"chan_[A-Za-z0-9_-]{1,128}", route["bindingId"])
                for route in routes):
            raise ValueError()
        for key in ("mcpUrl", "contextUrl"):
            url = urlsplit(value[key])
            if url.scheme not in {"https", "http"} or not url.hostname or url.username or url.password or url.query or url.fragment:
                raise ValueError()
        if urlsplit(value["mcpUrl"]).path != "/mcp/fde" or urlsplit(value["contextUrl"]).path != "/admin-api/fde/mcp/context":
            raise ValueError()
        return value
    except Exception:
        raise BridgeError("KR_MCP_BRIDGE_CONFIG", "企微业务委托桥接配置无效，请联系维护人员。") from None


def _route_allowed(config, binding_id, agent_id):
    """旧名单维持原授权，新增岗位只在明确配对的渠道生效。"""
    return (binding_id in config["bindingIds"] and agent_id in config["agentIds"]) or any(
        (route["bindingId"], route["agentId"]) == (binding_id, agent_id)
        for route in config.get("additionalRoutes", ()))


def _proof(config, origin):
    # 与 KR 上下文签名分离用途，来源证明不能被用作上下文接口签名。
    return hmac.new(config["serviceSecret"].encode(), b"KR_STAFFDECK_ORIGIN_V1\n" + _canonical(origin), hashlib.sha256).hexdigest()


def _fresh(db, model, identifier):
    from sqlmodel import select
    # 工具会话可能已缓存旧绑定，必须重新加载以便撤销即时生效。
    return db.exec(select(model).where(model.id == identifier).execution_options(populate_existing=True)).first()


def prepare_ingress(db, binding, event, session, actor, inbound):
    """仅由已验真的渠道处理路径调用；db.info 不接受来自 HTTP 请求的字段。"""
    db.info.pop(ORIGIN_KEY, None)
    if binding.channel != "wecom":
        return
    config = load_config()
    if not config or not _route_allowed(config, binding.id, session.agent_id):
        return
    from app.channels.service_identity import external_account_scope, external_identity_for_message, find_channel_identity
    from staffdeck_harness.runtime.services import runtime_services
    scope = external_account_scope(db, binding)
    external_id, _ = external_identity_for_message("wecom", is_group=inbound.is_group,
        conv_key=inbound.conv_key, from_user_id=inbound.from_user_id, account_scope=scope)
    mapping = find_channel_identity(db, binding.tenant_id, "wecom", external_id, scope)
    stored = (event.payload_json or {}).get("inbound") or {}
    if (binding.status != "active" or event.status != "processing"
            or event.config_revision != binding.config_revision
            or event.binding_id != binding.id or event.tenant_id != binding.tenant_id
            or event.channel != "wecom" or inbound.channel != "wecom"
            or event.event_id != inbound.event_id or stored.get("event_id") != inbound.event_id
            or stored.get("from_user_id") != inbound.from_user_id or not inbound.from_user_id
            or (event.payload_json or {}).get("account", {}).get("scope") != scope
            or (binding.config_json or {}).get("corp_id") != config["corpId"]
            or not mapping
            or mapping.staffdeck_user_id != actor.id
            or (session.tenant_id, session.user_id, session.channel_binding_id) != (binding.tenant_id, actor.id, binding.id)
            or session.external_conv_id != inbound.external_conv_id
            or session.channel_account_key != binding.external_account_key):
        _deny("企微来源、身份映射或渠道绑定已变化，请重新发送消息。")
    db.info[ORIGIN_KEY] = {
        "tenantId": binding.tenant_id, "actorId": actor.id, "agentId": session.agent_id,
        "sessionId": session.id, "bindingId": binding.id, "bindingRevision": binding.config_revision,
        "accountKey": binding.external_account_key, "accountScope": scope,
        "identityId": mapping.id, "externalIdentityId": external_id,
        "externalUserId": inbound.from_user_id, "corpId": config["corpId"],
        "inboundEventId": event.id, "clientTurnId": inbound.event_id,
        "namespace": runtime_services(db).namespace,
    }
    # 私聊原始附件数是申报和台账共同的入站边界，保留旧签名字段名供台账回溯。
    if stored.get("is_group") is False and stored.get("attachments"):
        db.info[ORIGIN_KEY]["ledgerAttachment"] = len(stored["attachments"])


def stamp_user_message(db, request, message):
    """只给当前渠道处理器新建的用户消息盖章；历史消息和网页请求不能补签。"""
    origin = db.info.pop(ORIGIN_KEY, None)
    if not origin:
        return
    config = load_config()
    if not config or request.channel != "wecom" or any((
        request.tenant_id != origin["tenantId"], request.user_id != origin["actorId"],
        request.agent_id != origin["agentId"], request.session_id != origin["sessionId"],
        request.client_turn_id != origin["clientTurnId"], message.session_id != origin["sessionId"],
        message.tenant_id != origin["tenantId"], message.role != "user",
    )):
        _deny()
    origin = {**origin, "userMessageId": message.id}
    attachments = getattr(request, "attachments", None) or []
    # 仅签入本次渠道实际暂存的元数据。模型可读的预览、工作区路径和历史消息均不能补签。
    if origin.get("ledgerAttachment"):
        origin["submissionFiles"] = _submission_manifest(attachments, origin["ledgerAttachment"])
    if origin.get("ledgerAttachment") == 1 and len(attachments) == 1:
        item = attachments[0]
        if (item.filename.lower().endswith((".xls", ".xlsx")) and item.sha256
                and 0 < item.size <= 5 * 1024 * 1024):
            origin["ledgerFile"] = {key: getattr(item, key) for key in (
                "id", "filename", "content_type", "size", "sha256"
            )}
    message.metadata_json = {**(message.metadata_json or {}), ORIGIN_KEY: {"origin": origin, "proof": _proof(config, origin)}}
    db.add(message)


def _submission_manifest(attachments, count):
    """与 KR FileSource 对齐。下载不全或身份重复时整批停止，避免误选同名文件。"""
    if not 0 < count <= 100 or len(attachments) != count:
        return []
    result = []
    seen = set()
    for item in attachments:
        if (not item.id or len(item.id) > 128 or item.id in seen or not item.filename.strip()
                or len(item.filename) > 255 or not 0 < item.size <= 16 * 1024 * 1024
                or not re.fullmatch("[a-f0-9]{64}", item.sha256 or "") or getattr(item, "error", None)):
            return []
        seen.add(item.id)
        result.append({key: getattr(item, key) for key in ("id", "filename", "size", "sha256", "content_type")})
    return result


def validate_origin(config, ctx, message, session, envelope, namespace):
    """纯校验核心：防止换用户、数字人、会话或用猜测的消息 ID 借用来源。"""
    if not ctx or not message or not session or not isinstance(envelope, dict):
        _deny()
    origin, proof = envelope.get("origin"), envelope.get("proof")
    if not isinstance(origin, dict) or not isinstance(proof, str) or not hmac.compare_digest(proof, _proof(config, origin)):
        _deny()
    expected = {"tenantId": ctx.tenant_id, "actorId": ctx.user_id, "agentId": ctx.agent_id,
        "sessionId": ctx.session_id, "userMessageId": ctx.turn_id, "namespace": namespace}
    if (ctx.channel != "wecom" or not ctx.run_id or any(origin.get(k) != v for k,v in expected.items())
            or message.id != ctx.turn_id or message.role != "user"
            or (message.tenant_id, message.session_id) != (ctx.tenant_id, ctx.session_id)
            or (session.tenant_id, session.user_id, session.agent_id, session.channel) != (ctx.tenant_id, ctx.user_id, ctx.agent_id, "wecom")
            or session.channel_binding_id != origin.get("bindingId")
            or session.channel_account_key != origin.get("accountKey")
            or not _route_allowed(config, origin.get("bindingId"), ctx.agent_id)
            or origin.get("corpId") != config["corpId"]
            or (message.metadata_json or {}).get("client_turn_id") != origin.get("clientTurnId")):
        _deny()
    return origin


def validate_live(config, origin, binding, event, identity, mounted_agent_ids, account_scope):
    """每次调用重查入站来源和当前渠道授权，不依赖上次缓存的可信状态。"""
    if not binding or not event or not identity:
        _deny("企微渠道或身份映射已撤销。")
    inbound = (event.payload_json or {}).get("inbound") or {}
    if (binding.status != "active" or binding.channel != "wecom"
            or binding.id != origin["bindingId"] or binding.tenant_id != origin["tenantId"]
            or binding.config_revision != origin["bindingRevision"]
            or binding.external_account_key != origin["accountKey"]
            or (binding.config_json or {}).get("corp_id") != config["corpId"]
            or account_scope != origin["accountScope"]
            or origin["agentId"] not in mounted_agent_ids
            or event.id != origin["inboundEventId"] or event.binding_id != binding.id
            or event.tenant_id != origin["tenantId"] or event.channel != "wecom"
            or event.config_revision != binding.config_revision or event.status not in {"processing", "done"}
            or event.event_id != origin["clientTurnId"] or inbound.get("event_id") != origin["clientTurnId"]
            or inbound.get("channel") != "wecom" or inbound.get("from_user_id") != origin["externalUserId"]
            or (event.payload_json or {}).get("account", {}).get("scope") != origin["accountScope"]
            or identity.id != origin["identityId"] or identity.tenant_id != origin["tenantId"]
            or identity.channel != "wecom" or identity.staffdeck_user_id != origin["actorId"]
            or identity.external_account_scope != origin["accountScope"]
            or identity.external_user_id != origin["externalIdentityId"]):
        _deny("企微渠道、消息来源或身份映射已变化，已拒绝业务调用。")


def request_grant(config, body, timeout_seconds):
    """严格签名原始 JSON 字节；禁止重定向、环境代理和错误正文进入模型。"""
    import httpx
    raw = _canonical(body)
    timestamp = str(int(time.time()))
    signature = base64.urlsafe_b64encode(hmac.new(config["serviceSecret"].encode(),
        timestamp.encode() + b"\nKR_MCP_CONTEXT\n" + raw, hashlib.sha256).digest()).decode().rstrip("=")
    try:
        with httpx.Client(timeout=min(10.0, timeout_seconds), follow_redirects=False, trust_env=False) as client:
            response = client.post(config["contextUrl"], content=raw, headers={
                "Content-Type": "application/json", "X-KR-Timestamp": timestamp, "X-KR-Signature": signature})
        if response.status_code != 200:
            if response.status_code in (401, 403, 429):
                raise BridgeError(*_PUBLIC_TOOL_ERRORS[_LEGACY_TOOL_ERROR_TYPES[str(response.status_code)]])
            raise BridgeError("KR_MCP_GRANT_UNAVAILABLE", "短期用户委托服务暂不可用；未执行业务调用。")
        result = response.json()
        if result.get("code") != 0:
            code = result.get("code")
            error_type = _LEGACY_TOOL_ERROR_TYPES.get(str(code)) if type(code) in (str, int) else None
            if error_type is not None:
                raise BridgeError(*_PUBLIC_TOOL_ERRORS[error_type])
            raise BridgeError("KR_MCP_GRANT_REJECTED", "中台拒绝签发当前用户委托，请核对企微账号状态及工具授权。")
        data = result.get("data") or {}
        token = data.get("token", "")
        if not re.fullmatch(r"krmcp_[A-Za-z0-9_-]{43}", token) or int(data.get("expiresAt", 0)) <= int(time.time()):
            raise ValueError()
        if data.get("sourceEventId") != body["eventId"]:
            raise ValueError()
        return token
    except BridgeError:
        raise
    except Exception:
        raise BridgeError("KR_MCP_GRANT_UNAVAILABLE", "未取得有效短期用户委托；未执行业务调用，请稍后重试。") from None


def logistics_origin(event, origin, source_tool):
    """只用已复查的企微私聊原文和附件签发物流业务凭据。"""
    # 旧后端只接受既有字段，已有工具的委托必须兼容分批发布。
    if source_tool not in (
        "purchase_logistics_proposal_prepare",
        "purchase_logistics_proposal_confirm",
        "purchase_logistics_proposal_get",
    ):
        return {}
    inbound = (event.payload_json or {}).get("inbound") or {}
    if inbound.get("is_group") is not False:
        return {}
    files = inbound.get("attachments") or []
    images = [
        item for item in files
        if item.get("kind") == "image" and item.get("media_id")
    ]
    result = {"privateWecomChat": True}
    if len(images) == 1:
        source = [origin["bindingId"], origin["inboundEventId"], images[0]["media_id"]]
        result["logisticsImageRef"] = hashlib.sha256(_canonical(source)).hexdigest()
    # 完整匹配本人这一条消息，避免引用、转述、模型摘要或图片文字被用作确认。
    reply = re.fullmatch(r"确认登记[ \t]+([A-Fa-f0-9]{10})[ \t]+([A-Za-z0-9._-]{1,64})",
        (inbound.get("text") or "").strip())
    if reply and not files:
        result["logisticsConfirmation"] = {"code": reply[1].upper(), "orderNo": reply[2]}
    return result


def ops_origin(event, source_tool):
    """仅给运维工具签发私聊来源。群消息、转述和附件不构成变更确认。"""
    if not source_tool.startswith("ops_"):
        return {}
    inbound = (event.payload_json or {}).get("inbound") or {}
    if inbound.get("is_group") is not False:
        return {}
    proof = {"tool": source_tool}
    reply = re.fullmatch(r"确认执行[ \t]+([a-f0-9]{32})", (inbound.get("text") or "").strip())
    if reply and not inbound.get("attachments"):
        proof["confirmedPreview"] = reply[1]
    return {"opsOrigin": proof}


def ledger_origin(event, tool):
    """报销台账仅允许企微私聊。确认动作与整条真人回复一致，不接受引文、附件或模型参数。"""
    if tool not in {
        "reimbursement_page", "reimbursement_preview", "reimbursement_import",
        "reimbursement_delete_preview", "reimbursement_delete",
    }:
        return {}
    inbound = (event.payload_json or {}).get("inbound") or {}
    if inbound.get("is_group") is not False:
        _deny("请在企业微信私聊中办理报销台账。")
    proof = {"tool": tool}
    action = {"reimbursement_import": "导入", "reimbursement_delete": "删除"}.get(tool)
    if action:
        match = re.fullmatch("确认" + action + r"[ \t]+([A-Fa-f0-9]{10})", (inbound.get("text") or "").strip())
        if not match or inbound.get("attachments"):
            raise BridgeError(*_PUBLIC_TOOL_ERRORS["CONFIRMATION_REQUIRED"])
        proof["code"] = match[1].upper()
    return {"privateWecomChat": True, "ledgerOrigin": proof}


def _ledger_file_origin(config, origin, previous):
    """只接受同一人同一绑定的连续受信消息。遇到其他附件或未签名消息，不回退到更早的文件。"""
    if origin.get("ledgerAttachment"):
        return origin.get("ledgerFile")
    for row in previous:
        envelope = (row.metadata_json or {}).get(ORIGIN_KEY) or {}
        source = envelope.get("origin")
        if not isinstance(source, dict) or source.get("userMessageId") != row.id:
            return None
        if not hmac.compare_digest(_proof(config, source), envelope.get("proof") or ""):
            return None
        if any(source.get(key) != origin.get(key) for key in (
            "tenantId", "actorId", "agentId", "sessionId", "bindingId", "bindingRevision",
            "accountKey", "accountScope", "identityId", "externalUserId", "corpId", "namespace",
        )):
            return None
        if source.get("ledgerAttachment"):
            return source.get("ledgerFile")
    return None


def _ledger_upload(db, config, origin, message, tool):
    """文件和月份可分开发送。确认轮按同一受信文件重新传输，KR 另验预览中的来源和摘要。"""
    from datetime import timedelta
    from sqlmodel import select
    from app.db.models import Message
    from app.session.attachment_store import read_staged_chat_attachment
    from app.session.session_schema import ChatAttachmentRead

    previous = db.exec(select(Message).where(
        Message.session_id == message.session_id, Message.tenant_id == message.tenant_id,
        Message.role == "user", Message.created_at < message.created_at,
        Message.created_at >= message.created_at - timedelta(minutes=15),
    ).order_by(Message.created_at.desc(), Message.id.desc()).limit(
        2 if tool == "reimbursement_import" else 1
    ))
    data = _ledger_file_origin(config, origin, previous)
    if not data:
        _deny("请在当前私聊中重新发送一份不超过 5 MB 的 xls 或 xlsx 报销月表。")
    attachment = ChatAttachmentRead.model_validate(data)
    content = read_staged_chat_attachment(
        attachment, tenant_id=message.tenant_id, user_id=origin["actorId"]
    )
    if not content or len(content) != attachment.size or len(content) > 5 * 1024 * 1024:
        _deny("报销原表已失效或内容不一致，请重新发送文件并预览。")
    return {key: data[key] for key in ("id", "filename", "size", "sha256")}, content


def _stage_ledger(config, token, tool, content, timeout_seconds):
    """同源独立二进制通道，失败不进入 MCP 执行。禁止外部地址、重定向和响应正文回显。"""
    import httpx

    url = config["contextUrl"].rsplit("/", 1)[0] + "/transfer/reimbursement"
    try:
        with httpx.Client(timeout=min(20.0, timeout_seconds), follow_redirects=False, trust_env=False) as client:
            response = client.post(url, headers={"Authorization": "Bearer " + token},
                data={"tool": tool}, files={"file": ("ledger", content, "application/octet-stream")})
        result = response.json() if response.status_code == 200 else {}
        if result.get("code") == 403 or response.status_code == 403:
            raise BridgeError(*_PUBLIC_TOOL_ERRORS["PERMISSION_DENIED"])
        if result.get("code") == 0 and result.get("data") is True:
            return
    except BridgeError:
        raise
    except Exception:
        raise BridgeError("KR_LEDGER_STAGE_FAILED", "报销原表传输失败，未导入，请重新预览。") from None
    raise BridgeError("KR_LEDGER_STAGE_FAILED", "暂存报销原表失败，未导入，请检查附件与导入授权。")


def _submission_sources(origin):
    """只接受当前已验签消息，不沿用台账的跨轮查找策略。"""
    files = origin.get("submissionFiles", [])
    if origin.get("ledgerAttachment") and not files:
        _deny("当前消息附件未完整登记，请检查文件大小和格式，再随本次申报重新发送。")
    return [{key: item[key] for key in ("id", "filename", "size", "sha256")} for item in files]


def _submission_upload(origin, source_file_id):
    """模型参数只用于从已签名集合中选择，按本人身份重读，原件变化时不申请委托。"""
    from app.session.attachment_store import read_staged_chat_attachment
    from app.session.session_schema import ChatAttachmentRead

    source = next((item for item in origin.get("submissionFiles", []) if item["id"] == source_file_id), None)
    if not source:
        _deny("所选附件不在本次可信来源中，请随申报消息重新发送。")
    attachment = ChatAttachmentRead.model_validate(source)
    content = read_staged_chat_attachment(
        attachment, tenant_id=origin["tenantId"], user_id=origin["actorId"])
    if not content or len(content) != source["size"] or hashlib.sha256(content).hexdigest() != source["sha256"]:
        _deny("申报附件已失效或内容不一致，请重新发送原件。")
    return {key: source[key] for key in ("id", "filename", "size", "sha256")}, content


def _stage_submission(config, token, source, content, timeout_seconds):
    """挂接与暂存必须共用同一份委托。只信任 KR 同源接口返回的完整来源回执。"""
    import httpx

    url = config["contextUrl"].rsplit("/", 1)[0] + "/transfer/stage"
    try:
        with httpx.Client(timeout=min(20.0, timeout_seconds), follow_redirects=False, trust_env=False) as client:
            response = client.post(url, headers={"Authorization": "Bearer " + token},
                data={"sourceFileId": source["id"]}, files={"file": ("source", content, "application/octet-stream")})
        result = response.json() if response.status_code == 200 else {}
        if response.status_code == 403 or result.get("code") in (403, 1030030001):
            raise BridgeError(*_PUBLIC_TOOL_ERRORS["PERMISSION_DENIED"])
        if result.get("code") == 0 and result.get("data") == source:
            return
    except BridgeError:
        raise
    except (httpx.HTTPError, ValueError, AttributeError):
        raise BridgeError("KR_SUBMISSION_STAGE_FAILED", "申报附件传输失败，未执行挂接。") from None
    raise BridgeError("KR_SUBMISSION_STAGE_FAILED", "申报附件暂存未确认，未执行挂接。")


def delegated_config(db, tool, connection, ctx, invocation_id, timeout_seconds, *, source_file_id=None):
    """只替换本次调用的 Authorization；发现凭据和共享 MCPServer 配置保持原样。"""
    config = load_config()
    protected = is_fde_connection(connection)
    if not config:
        if protected:
            _deny("企微业务委托桥接尚未配置，已拒绝使用发现凭据执行业务。")
        return connection
    if tool.mcp_server_id != config["serverId"]:
        if protected:
            _deny("该 MCP 服务尚未登记可信用户委托。")
        return connection
    if connection.get("url") != config["mcpUrl"] or connection.get("transport") != "streamable_http":
        _deny("业务 MCP 地址或传输方式已变化，请先核验服务配置。")
    if not ctx or not invocation_id:
        _deny()
    from app.db.models import Message, ChatSession, ChannelBinding, ChannelInboundEvent, ChannelIdentity
    from app.channels.storage import channel_session
    from app.channels.service_routing import mounted_agents
    from app.channels.service_identity import external_account_scope
    from staffdeck_harness.runtime.services import runtime_services
    message = _fresh(db, Message, ctx.turn_id)
    session = _fresh(db, ChatSession, ctx.session_id)
    envelope = (message.metadata_json or {}).get(ORIGIN_KEY) if message else None
    origin = validate_origin(config, ctx, message, session, envelope, runtime_services(db).namespace)
    if tool.tenant_id != ctx.tenant_id:
        _deny()
    with channel_session() as channel_db:
        binding = _fresh(channel_db, ChannelBinding, origin["bindingId"])
        event = _fresh(channel_db, ChannelInboundEvent, origin["inboundEventId"])
        identity = _fresh(channel_db, ChannelIdentity, origin["identityId"])
        mounted = [r.agent_id for r in mounted_agents(channel_db, binding)] if binding and not binding.team_id else []
        # 直连岗位须保持本次真实渠道挂载；团队转派需要独立的委托继承契约。
        validate_live(config, origin, binding, event, identity, mounted,
            external_account_scope(channel_db, binding) if binding else None)
        # 与执行器使用同一持久化源工具名，避免用可改显示名决定委托字段。
        tool_config = tool.config_json or {}
        source_name = str(tool_config.get("tool") or tool_config.get("tool_name") or "").strip()
        evidence = {**logistics_origin(event, origin, source_name), **ops_origin(event, source_name)}
        evidence.update(ledger_origin(event, source_name))
    event_key = "sd_" + hashlib.sha256((origin["inboundEventId"] + "\n" + ctx.run_id + "\n" + invocation_id).encode()).hexdigest()
    body = {"clientId": config["clientId"], "corpId": origin["corpId"],
        "externalUserId": origin["externalUserId"], "bindingId": origin["bindingId"],
        "agentId": ctx.agent_id, "eventId": event_key, "sessionId": ctx.session_id,
        "runId": ctx.run_id, "inboundEventId": origin["inboundEventId"],
        "userMessageId": message.id, "files": [], **evidence}
    content = None
    if source_name in ("reimbursement_preview", "reimbursement_import"):
        source, content = _ledger_upload(db, config, origin, message, source_name)
        body["files"] = [source]
    elif source_name == "submission_source_files":
        body["files"] = _submission_sources(origin)
    elif source_name == "submission_attach_source":
        # 挂接委托只携带本次选定的原件，不能借同一份令牌操作其余来源。
        source, content = _submission_upload(origin, source_file_id)
        body["files"] = [source]
    token = request_grant(config, body, timeout_seconds)
    if source_name == "submission_attach_source":
        _stage_submission(config, token, source, content, timeout_seconds)
    elif content is not None:
        _stage_ledger(config, token, source_name, content, timeout_seconds)
    # 不向日志输出来源正文、发送人、签名或令牌；关联键足以回查两侧审计。
    LOG.info("KR_MCP_DELEGATED invocation=%s source=%s agent=%s", invocation_id, event_key, ctx.agent_id)
    headers = {k:v for k,v in (connection.get("headers") or {}).items() if k.lower() != "authorization"}
    headers["Authorization"] = "Bearer " + token
    return {**connection, "headers": headers}
