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
