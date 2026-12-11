"""将 IT 报修登记送到禅道 REST API v2。"""
from __future__ import annotations

from hashlib import sha256
from html import escape
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, Any

import httpx

from app.db.models import Message
from app.tools.tool_schema import ToolError, ToolResult

if TYPE_CHECKING:
    from sqlmodel import Session
    from staffdeck_harness.contracts.invocation import InvocationContext

TOOL_ID = "tool_d75c1fe0a1754626"
TOOL_NAME = "it.ticket_create"
AGENT_ID = "agent_258e75c664b34151"
SOP_ID = "fault_report_v1"
STEP_ID = "register_ticket"
SITE = "http://192.168.0.14:8081/zentao"
API = f"{SITE}/api.php/v2"
CREATE_URL = f"{API}/bugs"
PRODUCT_ID = 21
ACCOUNT = "shibing"
PASSWORD_FILE = Path("/run/secrets/zentao_it_ticket_password")
PRIORITIES = {"urgent": 1, "high": 2, "medium": 3, "low": 4}
CONFIRMATIONS = {"确认登记", "同意登记", "确认提交", "同意提交"}


def _failed(code: str, message: str) -> ToolResult:
    return ToolResult(tool_name=TOOL_NAME, success=False, error=ToolError(code=code, message=message))


def _positive_id(value: Any) -> int:
    if type(value) is int and value > 0:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20:
        return int(value)
    return 0


def _record(response: httpx.Response, key: str) -> dict[str, Any]:
    response.raise_for_status()
    body = response.json()
    if not isinstance(body, dict) or body.get("status") == "fail":
        raise ValueError("禅道返回失败")
    record = body.get(key, body.get("data", body))
    if not isinstance(record, dict):
        raise ValueError("禅道记录格式无效")
    return record


def _text(arguments: dict[str, Any], field: str) -> str:
    value = arguments.get(field)
    return value.strip() if isinstance(value, str) else ""


def read_password() -> str:
    """容器只读挂载的凭据只在适配器进程内读取。"""
    return PASSWORD_FILE.read_text(encoding="utf-8").rstrip("\r\n")


def login(client: httpx.Client, *, timeout: float) -> str:
    password = read_password()
    if not password:
        raise ValueError("禅道登录凭据为空")
    response = client.post(f"{API}/users/login", json={"account": ACCOUNT, "password": password},
                           timeout=timeout)
    token = _record(response, "user").get("token")
    if not isinstance(token, str) or not token:
        raise ValueError("禅道未返回登录凭证")
    return token


def _confirmed(db: Session, context: InvocationContext) -> bool:
    # 以宿主传入的本轮用户消息为准，报告内容或模型提供的参数不能代替确认。
    message = db.get(Message, context.turn_id)
    return bool(message and (message.tenant_id, message.session_id, message.role) ==
                (context.tenant_id, context.session_id, "user")
                and message.content.strip().rstrip("。！!").strip() in CONFIRMATIONS)


def register_ticket(
    db: Session,
    arguments: dict[str, Any],
    *,
    context: InvocationContext | None,
    active_skill_id: str | None,
    timeout: float,
) -> ToolResult:
    """只受理已确认的登记步骤。创建已发出但结果不明时，保留原回执供人工核对。"""
    if (context is None or context.agent_id != AGENT_ID or active_skill_id != SOP_ID
            or context.step_id != STEP_ID or not context.task_frame_id):
        return _failed("NOT_ALLOWED", "请通过 IT 的故障报修流程登记。")
    if not _confirmed(db, context):
        return _failed("NOT_ALLOWED", "请先核对报修内容，再回复「确认登记」。")

    employee_id = _text(arguments, "employee_id")
    title = " ".join(_text(arguments, "title").split())
    description = _text(arguments, "description")
    if not employee_id or not title or not description:
        return _failed("INVALID_ARGUMENTS", "请补充报障人工号、标题、故障现象和影响范围。")

    # 与流程执行记录稳定关联，超时后可凭该编号在禅道核对原写入。
    identity = f"{context.tenant_id}/{context.session_id}/{context.task_frame_id}"
    reference = f"SD-IT-{sha256(identity.encode()).hexdigest()[:20]}"
    priority = _text(arguments, "priority") or "medium"
    if priority not in PRIORITIES:
        return _failed("INVALID_ARGUMENTS", "请使用约定的工单优先级。")
    fields = [
        ("报修编号", reference),
        ("报障人工号", employee_id),
        ("报障人", _text(arguments, "employee_name")),
        ("故障类别", _text(arguments, "category")),
        ("联系方式", _text(arguments, "contact")),
        ("故障与影响范围", description),
    ]
    payload = {
        "productID": PRODUCT_ID,
        "title": title,
        "type": "others",
        "openedBuild": ["trunk"],
        "assignedTo": ACCOUNT,
        "pri": PRIORITIES[priority],
        # 禅道步骤支持富文本。所有报修字段需按文本转义。
        "steps": "".join(f"<p>{label}：{escape(value).replace(chr(10), '<br>')}</p>"
                         for label, value in fields if value),
    }
    deadline = monotonic() + timeout

    def remaining() -> float:
        seconds = deadline - monotonic()
        if seconds <= 0:
            raise TimeoutError
        return min(seconds, 6)

    with httpx.Client(follow_redirects=False, trust_env=False) as client:
        try:
            token = login(client, timeout=remaining())
            write_timeout = remaining()
        except (OSError, httpx.HTTPError, ValueError):
            return _failed("GUARDED_HTTP_NOT_SENT", "禅道登录未通过，报修暂未提交，请联系 IT。")

        headers = {"Token": token}
        bug_id = 0
        try:
            created = _record(client.post(CREATE_URL, headers=headers, json=payload,
                                          timeout=write_timeout), "bug")
            bug_id = _positive_id(created.get("id"))
            if not bug_id:
                raise ValueError("禅道未返回 Bug 编号")
            bug = _record(client.get(f"{CREATE_URL}/{bug_id}", headers=headers,
                                     timeout=remaining()), "bug")
            assignee = bug.get("assignedTo")
            if isinstance(assignee, dict):
                assignee = assignee.get("account")
            product = bug.get("product")
            if isinstance(product, dict):
                product = product.get("id")
            creator = bug.get("openedBy")
            if isinstance(creator, dict):
                creator = creator.get("account")
            if (_positive_id(bug.get("id")) != bug_id or _positive_id(product) != PRODUCT_ID
                    or assignee != ACCOUNT or creator != ACCOUNT):
                raise ValueError("禅道回读与登记要求不一致")
        except (OSError, httpx.HTTPError, ValueError):
            detail = f"（禅道 Bug #{bug_id}）" if bug_id else ""
            return _failed("ZENTAO_WRITE_UNVERIFIED", f"登记结果待人工核对{detail}，报修编号 {reference}。")

    return ToolResult(tool_name=TOOL_NAME, success=True, data={
        "ticket_id": f"BUG-{bug_id}",
        "bug_id": bug_id,
        "bug_url": f"{SITE}/bug-view-{bug_id}.html",
        "status": "assigned",
        "priority": priority,
        "category": _text(arguments, "category"),
        "assignee": ACCOUNT,
        "message": "已在禅道登记并指派给 shibing。",
        "created_at": str(bug.get("openedDate") or ""),
        "report_reference": reference,
    })
