"""Constrain a purchase-draft confirmation using the current user's message."""

from __future__ import annotations

import re
from threading import Lock
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from staffdeck_harness.contracts.invocation import ModuleInvocation
    from staffdeck_harness.contracts.sources import ResourceDescriptor


_DRAFT_CONFIRMATION = re.compile(
    r"确认[ \t]*(?:[，,：:][ \t]*)?"
    r"(?:(?:只|仅)?(?:保存|存)(?:为)?(?:采购申请|采购)?草稿|(?:把|将)采购申请保存为草稿)"
    r"(?:[，,][ \t]*不提交(?:审批)?)?[。！？.!?]?"
)
_READ_TOOLS = frozenset({
    "business_form_types", "business_form_schema", "business_form_options",
    "company_search", "company_get", "project_search", "project_get",
    "product_search", "product_get", "submission_get", "submission_list",
    "submission_preview", "submission_attachments", "submission_source_files",
})
_READ_OPERATIONS = frozenset({"knowledge.search/v1", "general_skill.consume/v1"})
_TOOL_OPERATIONS = frozenset({"tool.invoke/v1", "mcp.invoke/v1"})


class PurchaseDraftControl:
    """A draft confirmation permits one save across the whole turn, including sibling frames."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._save_attempted = False

    @classmethod
    def from_user_message(cls, message: str) -> PurchaseDraftControl | None:
        # A quoted phrase, a planner paraphrase and an old turn cannot grant this action.
        return cls() if _DRAFT_CONFIRMATION.fullmatch(message.strip()) else None

    def refusal(
        self, invocation: ModuleInvocation, descriptors: list[ResourceDescriptor]
    ) -> str | None:
        if invocation.operation in _READ_OPERATIONS and not invocation.side_effecting:
            return None
        if invocation.operation in _TOOL_OPERATIONS and len(descriptors) == 1:
            descriptor = descriptors[0]
            name = descriptor.name
            if descriptor.operation == "mcp.invoke/v1" and name.startswith("fde_mcp."):
                name = name.removeprefix("fde_mcp.")
                # MCP sync stores POST for reads and writes. Use the FDE operation's
                # business contract, not the connector's transport method.
                if name in _READ_TOOLS:
                    return None
                if name == "submission_prepare" and invocation.arguments.get("formType") == "PURCHASE":
                    with self._lock:
                        if self._save_attempted:
                            return "这次已尝试保存草稿，请先核对保存结果。"
                        self._save_attempted = True
                    return None
        return "这次只确认保存采购申请草稿。提交审批或创建正式采购单需要另行确认。"
