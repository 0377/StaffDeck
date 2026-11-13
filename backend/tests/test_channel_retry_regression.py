"""Regression coverage for channel retries, notification deduplication and media caching."""
from datetime import timedelta
from types import SimpleNamespace

import pytest
from app.channels import service_intake as intake
from app.channels.adapters.base import ChannelInbound, ChannelInboundAttachment
from app.channels.attachment_bridge import inbound_attachments_to_chat
from app.core.harness_session_lease import HarnessSessionLeaseStore
from app.db.models import (
    ChannelBinding,
    ChannelDelivery,
    ChannelInboundEvent,
    ChatSession,
    HarnessSessionLeaseRecord,
    utc_now,
)
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine, select


def _engine():
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    SQLModel.metadata.create_all(engine)
    return engine


def test_release_retries_locked_database_without_deleting_replacement(monkeypatch):
    with Session(_engine()) as db:
        session = ChatSession(id="session", tenant_id="tenant")
        db.add(session)
        db.commit()
        store = HarnessSessionLeaseStore(db)
        lease = store.acquire(session)
        original = db.exec
        failures = []

        def transient(statement, *args, **kwargs):
            if str(statement).startswith("DELETE FROM harness_session_leases") and len(failures) < 2:
                failures.append(True)
                raise OperationalError("DELETE", {}, Exception("database is locked"))
            return original(statement, *args, **kwargs)

        monkeypatch.setattr(db, "exec", transient)
        monkeypatch.setattr("app.core.harness_session_lease.time.sleep", lambda _: None)
        store.release(lease)
        replacement = store.acquire(session)
        assert replacement.lease_owner != lease.lease_owner
        assert len(failures) == 2
        store.release(lease)
        assert db.get(HarnessSessionLeaseRecord, replacement.record_id) is not None
        store.release(replacement)


def test_duplicate_notice_is_staged_once():
    with Session(_engine()) as db:
        binding = ChannelBinding(
            id="binding", tenant_id="tenant", agent_id="agent", channel="wechat", name="test"
        )
        for _ in range(2):
            intake._stage_notice(
                db, binding, "conversation",
                {"to_user_id": "user", "context_token": "context"}, "busy",
                idempotency_key="same-event", final_for_event=True,
            )
            db.commit()
        rows = db.exec(select(ChannelDelivery)).all()
        assert len(rows) == 1
        assert rows[0].target_json["reaction_final"] is True


def test_busy_retry_waits_until_backoff_expires():
    engine = _engine()
    with Session(engine) as db:
        event = ChannelInboundEvent(
            id="inbound", tenant_id="tenant", binding_id="binding", channel="wecom",
            event_id="external", status="received",
            processor_lease_expires_at=utc_now() + timedelta(seconds=15),
        )
        db.add(event)
        db.commit()
    assert intake.claim_staged_inbound("inbound", db_engine=engine) is False
    with Session(engine) as db:
        event = db.get(ChannelInboundEvent, "inbound")
        event.processor_lease_expires_at = utc_now() - timedelta(seconds=1)
        db.add(event)
        db.commit()
    assert intake.claim_staged_inbound("inbound", db_engine=engine) is True


def test_channel_retry_reuses_verified_cache_and_rejects_wrong_owner_or_tampering(
    tmp_path, monkeypatch,
):
    from app.channels.adapters import base
    from app.session.attachment_store import _attachment_directory

    monkeypatch.setenv("ULTRARAG_DATA_DIR", str(tmp_path))
    calls = []

    def download(*args, **kwargs):
        calls.append(True)
        if len(calls) > 1:
            raise RuntimeError("expired signed URL")
        return b"uploaded content"

    monkeypatch.setattr(
        base, "get_channel_adapter", lambda _: SimpleNamespace(download_media=download)
    )
    binding = ChannelBinding(id="binding", tenant_id="tenant", channel="wecom")
    inbound = ChannelInbound(
        channel="wecom", event_id="event", from_user_id="user", to_user_id="bot",
        session_id="session", group_id="", context_token="context", text="", is_group=False,
        raw={}, attachments=[ChannelInboundAttachment(
            media_id="temporary", kind="file", filename="upload.txt", content_type="text/plain",
        )],
    )
    args = {"tenant_id": "tenant", "user_id": "user"}
    first = inbound_attachments_to_chat(binding, inbound, **args)
    second = inbound_attachments_to_chat(binding, inbound, **args)
    assert len(first) == len(second) == 1
    assert first[0].id == second[0].id
    assert second[0].text == "uploaded content"
    assert len(calls) == 1
    assert inbound_attachments_to_chat(
        binding, inbound, tenant_id="tenant", user_id="other"
    ) == []
    assert len(calls) == 2
    directory = _attachment_directory(attachment_id=first[0].id, **args)
    (directory / "payload").write_bytes(b"tampered")
    assert inbound_attachments_to_chat(binding, inbound, **args) == []
    assert len(calls) == 3


def test_failed_admission_releases_execution_deadline_for_retry(monkeypatch):
    engine = _engine()
    with Session(engine) as db:
        db.add(ChannelBinding(
            id="binding", tenant_id="tenant", agent_id="agent", channel="wecom", name="test"
        ))
        db.add(ChannelInboundEvent(
            id="event", tenant_id="tenant", binding_id="binding", channel="wecom",
            event_id="external", status="processing",
            processor_run_id=intake.current_processor_run_id(),
            processor_lease_expires_at=utc_now() + timedelta(seconds=900),
        ))
        db.commit()
    inbound = SimpleNamespace(external_conv_id="conversation", event_id="external")
    monkeypatch.setattr(intake, "_decode_and_validate_staged_event", lambda *args: inbound)
    monkeypatch.setattr(intake, "_stage_received_reaction", lambda *args: None)
    monkeypatch.setattr(intake, "_find_turn_user_message_in_conv", lambda *args: None)

    def failed(*args, **kwargs):
        raise RuntimeError("admission interrupted")

    monkeypatch.setattr(intake, "process_inbound", failed)
    with pytest.raises(RuntimeError, match="admission interrupted"):
        intake._process_claimed_staged_inbound("event", db_engine=engine)
    with Session(engine) as db:
        row = db.get(ChannelInboundEvent, "event")
        assert row.status == "received"
        assert row.processor_run_id is None
        assert row.processor_lease_expires_at is None
    assert intake.claim_staged_inbound("event", db_engine=engine) is True
