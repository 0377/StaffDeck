"""Shared reply rules for employee conversations and their public delivery."""

import re
from collections.abc import Mapping

BUSINESS_REPLY_INSTRUCTIONS = (
    "用同事看得懂的日常中文回复。先说结果，再说需要对方做什么。"
    "使用页面上看得见的业务名称，保留单据号、数量、金额和所需补充项。"
    "省略工具名、内部编号、字段名、调用清单、状态码、报错原文和调试过程。"
    "权限不足时直接说明哪一步没办成并请对方联系管理员核对权限，停止当前操作，"
    "不重试、不转人工。缺资料就问缺项。结果待核实就说明尚未确认，不能说已办成。"
)
PERMISSION_DENIED_REPLY = "权限不足，无法办理这项操作。请联系管理员核对权限。"
PURCHASE_DRAFT_DENIED_REPLY = "权限不足，采购申请草稿没保存。请联系管理员核对权限。"
UNCONFIRMED_REPLY = "暂时无法确认这项操作的结果。请先核对当前记录，再决定是否重试。"

_PERMISSION_DENIAL_CODES = frozenset({
    "PERMISSION_DENIED", "PRE_TOOL_DENIED", "CAPABILITY_AUTHORIZATION_REVOKED",
    "KR_MCP_PERMISSION_DENIED", "KR_MCP_TOOL_PERMISSION_DENIED", "TOOL_PERMISSION_DENIED",
})
_INTERNAL_TOKEN = re.compile(
    r"(?<![A-Za-z0-9_])`?(?:"
    r"fde_mcp\.[A-Za-z0-9_-]+|mcp__staffdeck__[A-Za-z0-9_]+"
    r"|(?:KR_MCP_|HARNESS_V\d_?|RUNTIME_STORAGE_)[A-Za-z0-9_]+"
    r"|LLM_ERROR|OK/SUCCEEDED|OUTCOME_UNKNOWN|(?:hrun|handoff|session|task)_[0-9a-f]{10,}"
    r"|(?:companyId|projectId|supplierId|draftId|orderId|orderItemId|payeeId|idempotencyKey|tool_id)"
    r"[ \t]*[:：= \t][ \t]*[A-Za-z0-9_:-]+"
    r"|(?:fieldErrors|input_schema|idempotencyKey|tool_id)[ \t]*[:：=]?)"
    r"`?(?![A-Za-z0-9_])", re.IGNORECASE,
)
_DIAGNOSTIC_HEADING = re.compile(
    r"^[#>* \t-]*(?:本轮实际调用|工具调用清单|内部执行记录)[ \t：:*]*$", re.MULTILINE,
)
_SQL_DUMP = re.compile(r"\[(?:SQL|parameters):[^\]]*(?:\]|$)", re.IGNORECASE)
_TRACEBACK = re.compile(
    r"^Traceback \(most recent call last\):[^\n]*\n"
    r"(?:(?:[ \t]+[^\n]*|[A-Za-z_][.\w]*(?:Error|Exception):[^\n]*)\n?)*",
    re.MULTILINE,
)
_FENCED_BLOCK = re.compile(r"(^[ \t]*```[^\n]*\n.*?^[ \t]*```[ \t]*(?:\n|$))", re.MULTILINE | re.DOTALL)
_PARENS = re.compile(r"([（(])([^（）()\n]*)([）)])")
_BUSINESS_STATUS_LABELS = {
    "PURCHASE": "采购申请单",
    "DRAFT": "草稿",
    "NEEDS_INPUT": "待补充信息",
    "TO_PAY": "待付款",
    "WAIT_FINANCE_CONFIRM": "待财务确认",
    "PAID": "已付款",
    "CANCELLED": "已取消",
    "KR_MCP_PERMISSION_DENIED": "权限不足",
    "KR_MCP_TOOL_PERMISSION_DENIED": "权限不足",
    "PURCHASE_DRAFT_ONLY": "本次只确认保存草稿",
}
_BUSINESS_STATUS = re.compile(
    rf"(?<![A-Za-z0-9_./-])(?:{'|'.join(_BUSINESS_STATUS_LABELS)})(?![A-Za-z0-9_/-]|\.[A-Za-z0-9])"
)


def is_permission_denial(error: object) -> bool:
    """Recognize a structured denial, never a model's guess about a failure."""
    if not isinstance(error, Mapping):
        return False
    code = error.get("code")
    if code == "CAPABILITY_RECOVERY_EXHAUSTED":
        details = error.get("details")
        code = details.get("cause_code") if isinstance(details, Mapping) else None
    return isinstance(code, str) and code in _PERMISSION_DENIAL_CODES


def project_business_reply(reply: str) -> str:
    """Remove diagnostic fragments without discarding the business text on the same line."""
    visible = []
    for index, part in enumerate(_FENCED_BLOCK.split(reply)):
        if index % 2:
            if not _contains_diagnostics(part):
                visible.append(part)
            continue
        part = _DIAGNOSTIC_HEADING.sub("", _SQL_DUMP.sub("", _TRACEBACK.sub("", part)))
        part = _BUSINESS_STATUS.sub(lambda match: _BUSINESS_STATUS_LABELS[match[0]], part)
        for line in part.splitlines(keepends=True):
            cleaned = _INTERNAL_TOKEN.sub("", line)
            if cleaned != line:
                # Drop punctuation left inside a removed note, not its ordinary explanation.
                def tidy_note(match: re.Match[str]) -> str:
                    inner = match[2].strip(" \t，,：:;；")
                    return f"{match[1]}{inner}{match[3]}" if inner else ""

                cleaned = _PARENS.sub(tidy_note, cleaned)
                if not cleaned.strip(" \t\r\n-*`：:。；;，,|/（）()"):
                    continue
            visible.append(cleaned)
    return "".join(visible).strip() or UNCONFIRMED_REPLY


def _contains_diagnostics(text: str) -> bool:
    return any(pattern.search(text) for pattern in (_INTERNAL_TOKEN, _SQL_DUMP, _TRACEBACK, _DIAGNOSTIC_HEADING))


def business_progress_label(text: str) -> str:
    """Show a business description only when it can stand on its own in chat."""
    if not re.search(r"[\u3400-\u9fff]", text) or _contains_diagnostics(text):
        return ""
    return project_business_reply(text)
