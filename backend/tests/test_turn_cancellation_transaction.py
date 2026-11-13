"""Cancellation reads must not flush the execution session or hide persisted cancellations."""
from app.core.turn_coordinator import TurnCoordinator
from app.db.models import AgentEvent, ChatSession, Message
from app.session.session_schema import ChatTurnRequest
from sqlmodel import Session, SQLModel, create_engine
from staffdeck_harness.runtime.services import LocalRuntimeServices


def test_cancellation_reads_fresh_transaction_without_flushing_pending_message(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'turn.db'}")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        db.info["staffdeck_runtime_services"] = LocalRuntimeServices(db)
        session = ChatSession(id="session", tenant_id="tenant")
        db.add(session)
        db.commit()
        # Leave the session expired and a message unflushed, as during a running model call.
        pending = Message(
            id="message", tenant_id="tenant", session_id="session", role="user", content="task"
        )
        db.add(pending)
        coordinator = TurnCoordinator.__new__(TurnCoordinator)
        coordinator.db = db
        coordinator.user_message_id = "message"
        request = ChatTurnRequest(tenant_id="tenant", client_turn_id="client", message="task")
        assert coordinator._is_cancelled(request, session) is False
        assert pending in db.new

        with Session(engine) as writer:
            writer.add(AgentEvent(
                tenant_id="tenant", session_id="session", event_type="stream_cancelled",
                payload_json={"client_turn_id": "client"},
            ))
            writer.commit()

        assert coordinator._is_cancelled(request, session) is True
        assert pending in db.new
        with Session(engine) as reader:
            assert reader.get(Message, "message") is None
