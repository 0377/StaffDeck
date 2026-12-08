from threading import RLock
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

from app.core import turn_coordinator as turns
from app.core.business_reply import (
    PERMISSION_DENIED_REPLY,
    PURCHASE_DRAFT_DENIED_REPLY,
    UNCONFIRMED_REPLY,
    is_permission_denial,
    project_business_reply,
)
from app.core.purchase_draft_control import PurchaseDraftControl
from app.core.task_request_compiler import CapabilityManifest, TaskExecutionResult, TaskRequirement
from app.session.session_schema import PlannedTaskFrame
from staffdeck_harness.bridge.control import ExecutionHost
from staffdeck_harness.contracts.invocation import ModuleResult


@pytest.mark.parametrize("channel,kind", [("wecom", "conversation"), ("web", "sop")])
@pytest.mark.parametrize("allowed", [False, True])
def test_confirm_save_purchase_draft(channel, kind, allowed, monkeypatch):
    """预览后确认仅调用一次保存，明确拒绝时拦住重试和模型请求的转接。"""
    requirement = TaskRequirement(task_frame_id="frame", kind=kind, goal="保存六类网线的采购草稿")
    host = NS(_invoke_lock=RLock(), fence=Mock(), slot=NS(finish=None), results=[], _emit=Mock())
    saved = []

    def save(name, arguments, _context):
        assert name == "tool_invoke"
        assert arguments["tool_id"] == "save_purchase_draft"
        if allowed:
            saved.append(arguments["arguments"]["data"])
            result = ModuleResult.ok({"status": "DRAFT"})
        else:
            result = ModuleResult.fail("KR_MCP_PERMISSION_DENIED", "internal role check")
        host.results.append({"tool_name": "fde_mcp.submission_prepare", "error": result.error})
        return result, None

    host.invoke_proxy = Mock(side_effect=save)
    execution = ExecutionHost(host, requirement)
    preview = {"formType": "PURCHASE", "data": {"lines": [{"itemName": "六类网线"}]}}
    assert saved == []

    def confirm(*_args, **_kwargs):
        arguments = {"tool_id": "save_purchase_draft", "arguments": preview}
        result, _ = execution.invoke_proxy("tool_invoke", arguments, NS())
        if not allowed:
            # Even if the model asks for another write in the same batch, it cannot run.
            execution.invoke_proxy("tool_invoke", {"tool_id": "submit_purchase"}, NS())
            return TaskExecutionResult(task_frame_id="frame", status="handoff",
                                       error=execution.recovery_blocked)
        assert result.success
        return TaskExecutionResult(task_frame_id="frame", status="completed",
                                   reply_fragment="采购申请草稿已保存，尚未提交审批。")

    coordinator = turns.TurnCoordinator.__new__(turns.TurnCoordinator)
    coordinator.store = Mock()
    coordinator.store.ensure_agent_loop.return_value = NS(id="loop", kind=kind, status="active")
    coordinator.store.start_run.return_value = NS(id="run")
    coordinator.store.execution_checkpoint.return_value = {}
    coordinator.services = Mock()
    coordinator.sop = Mock()
    coordinator.sop.after_execution.return_value = NS(step_result=None, continue_execution=False)
    coordinator.events = Mock()
    coordinator.db = Mock()
    coordinator.compiler = Mock()
    coordinator.compiler.compile.return_value = requirement
    coordinator.manifests = Mock()
    coordinator.manifests.build.return_value = CapabilityManifest()
    coordinator.task_agent = NS(run=confirm)
    coordinator.user_message_id = "confirm"
    coordinator.slash_command = None
    coordinator._raise_if_cancelled = Mock()
    for name in ("materialize_task_attachments", "validated_task_image_payloads",
                 "list_published_deliverables", "_sibling_task_intents"):
        monkeypatch.setattr(turns, name, lambda *a, **kw: [])
    monkeypatch.setattr("staffdeck_harness.runtime.services.execution_identity", lambda *a: None)
    session = NS(id="session", agent_id="agent", active_step_id=None, slots_json={})
    row = NS(id="row", task_id="frame", lease_owner="owner", attempt_no=1, kind=kind, skill_id=None,
             source_turn_id="confirm", step_id=None, slots_json={})
    frame = PlannedTaskFrame(kind=kind, decision="continue_active" if allowed else "handoff_human",
                             user_intent=requirement.goal)
    request = NS(tenant_id="company", channel=channel, message="确认保存草稿", attachments=[],
                 client_timezone="Asia/Shanghai", user_id="employee")
    result, _ = coordinator._run_frame(request, session, row, frame, None, None, [], [], 8)

    host.invoke_proxy.assert_called_once()
    coordinator.services.create_human_handoff_request.assert_not_called()
    if allowed:
        assert saved == [preview["data"]]
        assert result.status == "completed"
        assert turns._single_task_reply([result]) == "采购申请草稿已保存，尚未提交审批。"
    else:
        assert saved == []
        assert result.status == "failed"
        assert turns._single_task_reply([result]) == PURCHASE_DRAFT_DENIED_REPLY
        assert result.error["code"] == "KR_MCP_PERMISSION_DENIED"
        coordinator.sop.after_execution.assert_not_called()
        assert coordinator.store.finish_frame.call_args.kwargs["status"] == "failed"


@pytest.mark.parametrize("staff", ["行政", "财务", "老板助理", "IT", "运维工程师", "人事", "法务", "整体智能体"])
def test_common_reply_preserves_business_numbers_and_drops_internal_details(staff):
    reply = (f"{staff}已查到采购单 PO26120005，共 2 箱，200 元，目前TO_PAY。\n\n"
             "项目：数字人测试甲项目（projectId 286）\n"
             "本轮实际调用\n- fde_mcp.purchase_order_get：OK/SUCCEEDED")
    assert project_business_reply(reply) == (
        f"{staff}已查到采购单 PO26120005，共 2 箱，200 元，目前待付款。\n\n项目：数字人测试甲项目"
    )


def test_missing_information_and_uncertain_outcomes_remain_distinct_from_permissions():
    question = "这批网线要买多少米？"
    assert project_business_reply(question) == question
    assert project_business_reply("KR_MCP_EXECUTION_ERROR [SQL: INSERT INTO drafts]") == UNCONFIRMED_REPLY
    assert not is_permission_denial({"code": "OUTCOME_UNKNOWN", "message": "权限待核对"})
    assert not is_permission_denial({"code": "KR_MCP_RECORD_UNAVAILABLE"})
    assert is_permission_denial({"code": "KR_MCP_TOOL_PERMISSION_DENIED"})
    assert "权限不足" in PERMISSION_DENIED_REPLY


def test_permission_denial_does_not_queue_a_completed_sop_for_continuation():
    preview = TaskExecutionResult(task_frame_id="frame", status="completed", reply_fragment="请确认草稿。")
    denied = TaskExecutionResult(task_frame_id="frame", status="failed",
                                 error={"code": "PERMISSION_DENIED"})
    assert turns._defer_failed_step_after_completed_checkpoint(denied, [preview]) is denied


@pytest.mark.parametrize(("raw", "visible"), [
    ("采购单 PO26120005 为 2 箱，共 200 元（orderId: 286，由系统生成）。",
     "采购单 PO26120005 为 2 箱，共 200 元（由系统生成）。"),
    ("本次保存失败（fde_mcp.submission_prepare）。请补充采购数量后再试。",
     "本次保存失败。请补充采购数量后再试。"),
    ("系统返回KR_MCP_PERMISSION_DENIED，请核对权限。", "系统返回权限不足，请核对权限。"),
    ("文件名：DRAFT.xlsx\n当前状态TO_PAY", "文件名：DRAFT.xlsx\n当前状态待付款"),
    ("请补充数量。\n```text\n[SQL: INSERT INTO drafts]\n```\n确认后可以保存草稿。",
     "请补充数量。\n确认后可以保存草稿。"),
])
def test_reply_removes_only_internal_fragments(raw, visible):
    assert project_business_reply(raw) == visible


def test_draft_guard_requires_a_current_standalone_confirmation():
    assert PurchaseDraftControl.from_user_message("确认，只保存采购申请草稿。") is not None
    assert PurchaseDraftControl.from_user_message("请告诉我“确认保存草稿”的含义") is None
    assert PurchaseDraftControl.from_user_message("确认提交采购申请") is None
