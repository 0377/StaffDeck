"""真实 SQLite 锁冲突之后，进度日志及下一次能力调用仍须可用。"""
from threading import Event, RLock, Thread
from types import SimpleNamespace

import pytest
from app.db.models import AgentEvent
from app.observability.event_log import EventLog
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlmodel import Session, SQLModel, create_engine, select
from staffdeck_harness.capabilities.host import CapabilityHost
from staffdeck_harness.runtime.services import LocalRuntimeServices


@pytest.fixture
def engine(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'locked.db'}",
                          connect_args={"check_same_thread": False, "timeout": 0.01})
    SQLModel.metadata.create_all(engine)
    yield engine
    engine.dispose()


def test_checkpoint_retries_short_writer_lock_in_a_fresh_transaction(engine):
    locked, release = Event(), Event()
    conflicts = []
    def unlock_after_conflict(ctx):
        conflicts.append(ctx.original_exception)
        release.set()
    event.listen(engine, "handle_error", unlock_after_conflict)
    # 首个模型对象会配置全库 ORM mapper；必须先预热，不能让初始化耗时绕过持锁窗口。
    AgentEvent(tenant_id="t", session_id="warmup", event_type="warmup")

    def writer():
        with engine.connect() as conn:
            conn.execute(text("BEGIN IMMEDIATE"))
            locked.set()
            # 等到读者真实遇到锁冲突才释放；不依赖机器速度与首轮 mapper 初始化耗时。
            release.wait(3)
            conn.rollback()

    thread = Thread(target=writer)
    thread.start()
    assert locked.wait(1)
    try:
        with Session(engine) as db:
            db.info["staffdeck_runtime_services"] = LocalRuntimeServices(db)
            EventLog(db).record_checkpoint("t", "s", "progress", {"step": 1})
            assert db.exec(select(AgentEvent)).one().event_type == "progress"
            assert conflicts, "test must exercise a real SQLite lock conflict"
    finally:
        release.set()
        thread.join(2)


def test_failed_capability_transaction_does_not_poison_next_call(engine):
    # 不模拟 PendingRollbackError；让真实 SQLite flush 失败，再复用同一个 Host。
    with Session(engine) as db, engine.connect() as writer:
        host = object.__new__(CapabilityHost)
        host.db = db
        host._invoke_lock = RLock()
        host.registry = None

        def invoke(_inv):
            db.add(AgentEvent(tenant_id="t", session_id="s", event_type="probe"))
            db.commit()
            return SimpleNamespace(success=True), None

        host._invoke = invoke
        writer.execute(text("BEGIN IMMEDIATE"))
        with pytest.raises(OperationalError):
            host.invoke(SimpleNamespace(operation="knowledge.search/v1"))
        writer.rollback()
        result, _ = host.invoke(SimpleNamespace(operation="knowledge.search/v1"))
        assert result.success
        assert len(db.exec(select(AgentEvent)).all()) == 1


def test_exhausted_trace_retry_keeps_the_primary_turn_usable(engine, monkeypatch):
    # 真实持锁覆盖重试窗口。进度记录失败后，主会话仍能提交最终结果。
    from app.observability import event_log

    monotonic = iter((0, 3)).__next__
    monkeypatch.setattr(event_log, "monotonic", monotonic)
    with Session(engine) as db, engine.connect() as writer:
        writer.execute(text("BEGIN IMMEDIATE"))
        log = EventLog(db)
        assert log.record_checkpoint("t", "s", "progress", {}) is None
        writer.rollback()
        log.record("t", "s", "turn_completed", {})
        db.commit()
        assert [item.event_type for item in db.exec(select(AgentEvent))] == ["turn_completed"]


@pytest.mark.parametrize("reconciled_while_waiting", [False, True])
@pytest.mark.parametrize("confirmed_result", [True, False])
def test_ledger_persists_an_existing_tool_result_after_a_real_writer_conflict(
    engine, reconciled_while_waiting, confirmed_result,
):
    from app.db.models import HarnessInvocationRecord
    from staffdeck_harness.capabilities.ledger import InvocationLedger
    from staffdeck_harness.contracts.errors import OutcomeUnknown
    from staffdeck_harness.contracts.invocation import InvocationContext, ModuleInvocation, ModuleResult

    with Session(engine) as db:
        ledger = InvocationLedger(db)
        invocation = ModuleInvocation("call", "mcp", "mcp.invoke/v1", {"tool_id": "tool"},
                                     InvocationContext("t", "a", "u", "s", "turn", "wecom"),
                                     side_effecting=True)
        entry = ledger.start(invocation)
        ledger_id = entry.row.id
        executions = []

        def provider():
            executions.append(1)
            if confirmed_result:
                return ModuleResult.ok({"version": 2})
            return ModuleResult.fail("NETWORK_TIMEOUT", "回执超时")

        def on_unknown():
            # 用同一数据库事务记录接管请求，验证重试不会丢失或重复登记。
            db.add(AgentEvent(tenant_id="t", session_id="s", event_type="handoff_requested"))

        result = provider()
        locked, release = Event(), Event()
        event.listen(engine, "handle_error", lambda ctx: release.set())

        def writer():
            with engine.connect() as connection:
                connection.execute(text("BEGIN IMMEDIATE"))
                locked.set()
                release.wait(3)
                if reconciled_while_waiting:
                    connection.execute(text("UPDATE harness_invocations SET status='outcome_unknown' WHERE id=:id"),
                                       {"id": ledger_id})
                    connection.commit()
                else:
                    connection.rollback()

        thread = Thread(target=writer)
        thread.start()
        assert locked.wait(1)
        try:
            if reconciled_while_waiting:
                with pytest.raises(OutcomeUnknown):
                    ledger.finish(entry, result, on_unknown=on_unknown)
                assert db.get(HarnessInvocationRecord, ledger_id).status == "outcome_unknown"
            else:
                receipt = ledger.finish(entry, result, on_unknown=on_unknown)
                assert receipt.status == ("completed" if confirmed_result else "outcome_unknown")
                if confirmed_result:
                    assert db.exec(select(HarnessInvocationRecord)).one().response_cache_json["data"] == {"version": 2}
            handoff_count = int(not reconciled_while_waiting and not confirmed_result)
            assert len(db.exec(select(AgentEvent)).all()) == handoff_count
            assert release.is_set(), "必须触发真实 SQLite 写锁冲突"
            assert executions == [1]
        finally:
            release.set()
            thread.join(2)


def test_capability_mcp_preserves_an_uncertain_result_without_publishing_sql(monkeypatch):
    import asyncio
    import sqlite3
    from staffdeck_harness.bridge.capability_mcp import ActivationRegistry, CapabilityMcpServer

    def invoke(*_args):
        raise OperationalError("update harness_invocations", {"id": "private"},
                               sqlite3.OperationalError("database is locked"))

    server = CapabilityMcpServer(ActivationRegistry())
    activation = SimpleNamespace(host=SimpleNamespace(invoke_proxy=invoke), calls=0,
                                 context_factory=None)
    monkeypatch.setattr(server, "_activation", lambda _ctx: activation)
    response = asyncio.run(server._call_tool(None, SimpleNamespace(name="read_schema", arguments={})))
    wire = response.model_dump(by_alias=True)
    assert wire["isError"] is True
    assert wire["structuredContent"]["error"]["code"] == "RUNTIME_STORAGE_BUSY"
    assert not any(value in str(wire) for value in ("private", "harness_invocations"))
    assert activation.calls == 1
