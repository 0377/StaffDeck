"""覆盖报修授权、真实请求映射及外部写入回执。"""
import json
from dataclasses import replace
from types import SimpleNamespace

import httpx
import pytest
from sqlmodel import Session, SQLModel, create_engine

from app.db.models import Message, Tool
from app.tools import zentao_it_ticket as ticket
from app.tools.tool_executor import ToolExecutor
from app.tools.tool_schema import ToolCall
from staffdeck_harness.capabilities.ledger import InvocationLedger
from staffdeck_harness.composition.local_sources import LocalResourceCatalog
from staffdeck_harness.contracts.errors import OutcomeUnknown
from staffdeck_harness.contracts.invocation import InvocationContext, ModuleInvocation, ModuleResult
from staffdeck_harness.runtime.external_tasks import local_definition


@pytest.fixture
def context():
    return InvocationContext("tenant", ticket.AGENT_ID, "operator", "session", "confirmation",
                             "open_api", task_frame_id="fault_submission", step_id=ticket.STEP_ID)


@pytest.fixture
def db(context):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(Message(id=context.turn_id, tenant_id=context.tenant_id,
                            session_id=context.session_id, role="user", content="确认登记。"))
        session.add(Tool(id=ticket.TOOL_ID, tenant_id=context.tenant_id, name=ticket.TOOL_NAME,
                         method="POST", url=ticket.CREATE_URL, input_schema={"type": "object"}))
        session.commit()
        yield session
    engine.dispose()


@pytest.fixture
def transport(monkeypatch):
    original = httpx.Client
    requests = []
    responses = []

    def handle(request):
        requests.append(request)
        response = responses.pop(0)
        if response == "timeout":
            raise httpx.ReadTimeout("write outcome unknown")
        status, body = response
        return httpx.Response(status, json=body)

    def client(**kwargs):
        assert kwargs == {"follow_redirects": False, "trust_env": False}
        return original(transport=httpx.MockTransport(handle), **kwargs)

    monkeypatch.setattr(ticket.httpx, "Client", client)
    monkeypatch.setattr(ticket, "read_password", lambda: "mock-password")
    return requests, responses


def invoke(db, context, **overrides):
    arguments = {"employee_id": "007", "title": "终端 无法启动", "description": "单机 <异常>\n影响一人",
                 "employee_name": "张三", "category": "hardware", "contact": "分机 10"}
    arguments.update(overrides)
    return ticket.register_ticket(db, arguments, context=context, active_skill_id=ticket.SOP_ID,
                                  timeout=10)


@pytest.mark.parametrize(("priority", "expected"), [(None, 3), ("urgent", 1), ("low", 4)])
def test_create_and_read_back_bug(db, context, transport, priority, expected):
    requests, responses = transport
    responses.extend([(200, {"status": "success", "token": "mock-token"}),
                      (201, {"status": "success", "id": "602"}),
                      (200, {"id": 602, "product": 21, "assignedTo": "shibing",
                             "openedBy": "shibing"})])
    result = invoke(db, context, priority=priority)
    assert result.success and result.data["ticket_id"] == "BUG-602"
    assert result.data["bug_url"] == f"{ticket.SITE}/bug-view-602.html"
    login, create, read = requests
    assert [(r.method, r.url.path) for r in requests] == [
        ("POST", "/zentao/api.php/v2/users/login"), ("POST", "/zentao/api.php/v2/bugs"),
        ("GET", "/zentao/api.php/v2/bugs/602"),
    ]
    assert json.loads(login.content) == {"account": "shibing", "password": "mock-password"}
    assert create.headers["Token"] == read.headers["Token"] == "mock-token"
    payload = json.loads(create.content)
    steps = payload.pop("steps")
    assert payload == {"productID": 21, "title": "终端 无法启动", "type": "others",
                       "openedBuild": ["trunk"], "assignedTo": "shibing", "pri": expected}
    assert "单机 &lt;异常&gt;<br>影响一人" in steps
    for value in ("007", "张三", "hardware", "分机 10", result.data["report_reference"]):
        assert value in steps


@pytest.mark.parametrize("message", ["不确认登记", "确认登记，先不要提交", "请登记这条报修"])
def test_rejection_or_unconfirmed_message_cannot_write(db, context, transport, message):
    requests, _ = transport
    db.get(Message, context.turn_id).content = message
    assert invoke(db, context).error.code == "NOT_ALLOWED"
    assert not requests


def test_requires_current_sop_node_and_business_information(db, context, transport):
    requests, _ = transport
    assert invoke(db, replace(context, step_id="collect_fault_info")).error.code == "NOT_ALLOWED"
    assert invoke(db, replace(context, agent_id="other")).error.code == "NOT_ALLOWED"
    assert invoke(db, context, employee_id=" ").error.code == "INVALID_ARGUMENTS"
    assert invoke(db, context, description="").error.code == "INVALID_ARGUMENTS"
    assert not requests


def test_executor_rejects_untrusted_context_and_old_mock_target(db, context, transport, monkeypatch):
    requests, _ = transport
    executor = ToolExecutor(db)
    monkeypatch.setattr(executor, "scope_error", lambda *args, **kwargs: None)
    call = ToolCall(name=ticket.TOOL_NAME)
    assert executor.execute(context.tenant_id, call).error.code == "NOT_ALLOWED"
    row = db.get(Tool, ticket.TOOL_ID)
    row.url = "http://mock.invalid/api/mock/it/ticket_create"
    assert executor.execute(context.tenant_id, call).error.code == "TOOL_NOT_AVAILABLE"
    assert not requests


def test_harness_http_provider_delegates_to_trusted_executor(db, context, transport, monkeypatch):
    requests, responses = transport
    arguments = {"employee_id": "007", "title": "终端异常", "description": "一台终端无法启动"}
    invocation = ModuleInvocation("call", "tool", "tool.invoke/v1",
                                  {**arguments, "tool_id": ticket.TOOL_ID}, context,
                                  binding_id=ticket.TOOL_ID)
    assert local_definition(db, invocation, active_sop_id=ticket.SOP_ID) is None
    executor = ToolExecutor(db)
    row = db.get(Tool, ticket.TOOL_ID)
    assert executor.execute_sync_http(row, arguments).error.code == "NOT_ALLOWED"
    assert not requests

    monkeypatch.setattr(executor, "scope_error", lambda *args, **kwargs: None)
    responses.extend([(200, {"token": "mock-token"}), (200, {"id": 602}),
                      (200, {"id": 602, "product": 21, "assignedTo": "shibing",
                             "openedBy": "shibing"})])
    result = executor.execute(
        context.tenant_id, ToolCall(name=ticket.TOOL_NAME, arguments=arguments),
        active_skill_id=ticket.SOP_ID, agent_id=context.agent_id, trusted_context=context,
    )
    assert result.success and result.data["bug_id"] == 602
    assert sum(r.url.path.endswith("/bugs") and r.method == "POST" for r in requests) == 1


def test_login_rejection_does_not_send_business_write(db, context, transport):
    requests, responses = transport
    responses.append((403, {"status": "fail", "message": "private login error"}))
    result = invoke(db, context)
    assert result.error.code == "GUARDED_HTTP_NOT_SENT"
    assert "private login error" not in result.error.message
    assert len(requests) == 1


@pytest.mark.parametrize("failed_readback", [False, True])
def test_unknown_write_keeps_claim_for_same_step_even_with_changed_args(
    db, context, transport, monkeypatch, failed_readback,
):
    requests, responses = transport
    responses.append((200, {"token": "mock-token"}))
    if failed_readback:
        responses.extend([(200, {"id": 602}), (503, {})])
    else:
        responses.append("timeout")
    monkeypatch.setattr("app.agents.branching.get_agent", lambda *args: None)
    monkeypatch.setattr("app.core.capability_manifest.tool_snapshot_digest", lambda *args: "digest")
    monkeypatch.setattr("staffdeck_harness.composition.projection.live_resource_ref",
                        lambda *args, **kwargs: SimpleNamespace())
    resource_context = SimpleNamespace(tenant_id=context.tenant_id, staff_id=context.agent_id)
    descriptor = LocalResourceCatalog(db).resolve(
        resource_context, "tool", ticket.TOOL_ID, "tool.invoke/v1",
    )
    inv = ModuleInvocation("first", "tool", "tool.invoke/v1",
                           {"tool_id": ticket.TOOL_ID, "title": "original"}, context,
                           binding_id=ticket.TOOL_ID, side_effecting=descriptor.side_effecting,
                           idempotency_key_fields=descriptor.idempotency_key_fields,
                           replayable=descriptor.replayable)
    ledger = InvocationLedger(db)
    entry = ledger.start(inv)
    result = invoke(db, context)
    assert result.error.code == "ZENTAO_WRITE_UNVERIFIED"
    assert "SD-IT-" in result.error.message
    receipt = ledger.finish(entry, ModuleResult.fail(result.error.code, result.error.message))
    assert receipt.status == "outcome_unknown"
    with pytest.raises(OutcomeUnknown):
        ledger.replay_or_block(replace(inv, invocation_id="second",
                                       arguments={"tool_id": ticket.TOOL_ID, "title": "rewritten"}))
    assert sum(r.url.path.endswith("/bugs") and r.method == "POST" for r in requests) == 1
