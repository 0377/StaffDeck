from __future__ import annotations

from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine, select

from app.db.models import AgentEvent, ChatSession
from app.observability.event_log import EventLog
from staffdeck_harness.runtime.services import LocalRuntimeServices


def _test_db() -> Session:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    SQLModel.metadata.create_all(engine)
    return Session(engine)


def test_record_invokes_event_sink_with_traced_payload() -> None:
    received: list[tuple[str, dict]] = []

    def sink(event_type: str, payload: dict) -> None:
        received.append((event_type, dict(payload)))

    with _test_db() as db:
        events = EventLog(db, event_sink=sink)
        events.bind_turn("turn_1", "client_turn_1")
        events.record(
            "tenant_demo",
            "session_test",
            "step_result",
            {"reply": "ok"},
        )

    assert len(received) == 1
    event_type, payload = received[0]
    assert event_type == "step_result"
    assert payload["reply"] == "ok"
    assert payload["turn_id"] == "turn_1"
    assert payload["user_message_id"] == "turn_1"
    assert payload["client_turn_id"] == "client_turn_1"


def test_event_sink_none_does_not_raise() -> None:
    with _test_db() as db:
        events = EventLog(db)
        events.bind_turn("turn_1")
        event = events.record(
            "tenant_demo",
            "session_test",
            "step_result",
            {"reply": "ok"},
        )
    assert event.event_type == "step_result"
    assert event.payload_json["turn_id"] == "turn_1"


def test_event_sink_exception_does_not_propagate() -> None:
    def broken_sink(event_type: str, payload: dict) -> None:
        raise RuntimeError("sink exploded")

    with _test_db() as db:
        events = EventLog(db, event_sink=broken_sink)
        events.bind_turn("turn_1")
        event = events.record(
            "tenant_demo",
            "session_test",
            "step_result",
            {"reply": "ok"},
        )
    assert event.event_type == "step_result"


def test_checkpoint_is_visible_without_flushing_main_session(tmp_path) -> None:
    engine = create_engine(f"sqlite:///{tmp_path / 'events.db'}")
    SQLModel.metadata.create_all(engine)
    received = []
    with Session(engine) as db:
        db.info["staffdeck_runtime_services"] = LocalRuntimeServices(db)
        pending = ChatSession(id="pending", tenant_id="tenant")
        db.add(pending)
        events = EventLog(db, event_sink=lambda kind, payload: received.append((kind, payload)))
        events.bind_turn("turn", "client")
        events.execution_engine = "harness_v3"
        events.record_checkpoint("tenant", "session", "progress", {"phase": "running"})
        assert pending in db.new
        with Session(engine) as reader:
            assert reader.get(ChatSession, "pending") is None
            row = reader.exec(select(AgentEvent)).one()
            assert row.payload_json["turn_id"] == "turn"
            assert row.payload_json["client_turn_id"] == "client"
            assert row.payload_json["execution_engine"] == "harness_v3"
    assert received[0][0] == "progress"
