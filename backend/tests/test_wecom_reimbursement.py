"""验证企微报销批次挂载、私聊原路投递及分片协议，不访问真实企微。"""

import asyncio
import base64
import hashlib
from concurrent.futures import Future
from types import SimpleNamespace

import pytest
from sqlmodel import Session, SQLModel, create_engine, select

from app.channels.adapters.wecom import WeComAdapter
from app.channels.attachment_bridge import channel_attachment_cache_id
from app.channels.service_identity import external_account_scope
from app.channels.wecom_reimbursement import collect_batch, FileDeliveryRejected, send_file, stage_files
from app.db.models import ChannelBinding, ChannelDelivery, ChannelIdentity, ChannelInboundEvent, ChatSession, Message
from app.session.attachment_store import stage_chat_attachment
from app.session.session_schema import ChatAttachmentRead


@pytest.fixture
def db():
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as session:
        yield session


def _message(db, sid, text, *, role="user", metadata=None):
    row = Message(tenant_id="org", session_id=sid, role=role, content=text, metadata_json=metadata or {})
    db.add(row)
    db.flush()
    return row


def test_batch_collects_only_after_explicit_start_and_deduplicates(db, tmp_path, monkeypatch):
    monkeypatch.setattr("app.paths.user_data_dir", lambda: tmp_path)
    session = SimpleNamespace(id="private-session", tenant_id="org", user_id="user-1")

    def add(file_id, content):
        return stage_chat_attachment(ChatAttachmentRead(
            id=file_id, filename=f"{file_id}.pdf", content_type="application/pdf",
            kind="pdf", size=len(content),
        ), content, tenant_id=session.tenant_id, user_id=session.user_id)

    def uploaded(sid, part):
        _message(db, sid, "读附件", metadata={"client_turn_id": "event", "attachments": [part.model_dump()]})

    uploaded(session.id, add("old", b"old"))
    assert collect_batch(db, session, "打包本批报销材料", [])[0] == []
    _message(db, session.id, "开始收集报销材料")
    current = add("invoice", b"same")
    uploaded(session.id, current)
    uploaded(session.id, add("copy", b"same"))
    uploaded("another-session", add("outside", b"outside"))
    payment = add("payment", b"payment")
    result, instructions = collect_batch(db, session, "打包本批报销材料", [payment])
    assert [part.id for part in result] == [current.id, payment.id]
    assert "本私聊" in instructions
    assert collect_batch(db, session, "查采购", [payment]) == ([payment], None)


@pytest.fixture
def recent_uploads(db, tmp_path, monkeypatch):
    monkeypatch.setattr("app.paths.user_data_dir", lambda: tmp_path)
    session = ChatSession(
        id="recent", tenant_id="org", user_id="user-1", channel="wecom",
        channel_binding_id="finance", channel_target_json={"to_user_id": "sender"},
    )

    def upload(event_id, body, *, sid=session.id, user_id=session.user_id, sender="sender"):
        db.add(ChannelInboundEvent(
            tenant_id="org", binding_id="finance", event_id=event_id, channel="wecom",
            payload_json={"inbound": {
                "is_group": False, "from_user_id": sender, "attachments": [{"kind": "file"}],
            }},
            target_json={"to_user_id": sender}, status="done",
        ))
        parts = []
        if body is not None:
            part = ChatAttachmentRead(
                id=channel_attachment_cache_id(
                    tenant_id="org", user_id=user_id, binding_id="finance", event_id=event_id,
                    index=1,
                ),
                filename=f"{event_id}.pdf", content_type="application/pdf", kind="pdf",
                size=len(body),
            )
            parts.append(stage_chat_attachment(part, body, tenant_id="org", user_id=user_id))
        _message(db, sid, "请读取并用一句话概括。", metadata={
            "client_turn_id": event_id, "attachments": [part.model_dump() for part in parts],
        })
        return parts[0] if parts else None

    return session, upload


def test_organize_automatically_mounts_the_five_recent_originals(db, recent_uploads):
    session, upload = recent_uploads
    upload("previous-batch", b"old")
    _message(db, session.id, "整理报销材料：上个月")
    files = []
    for number in range(5):
        files.append(upload(f"current-{number}", f"original {number}".encode()))
        _message(db, session.id, "已读取一份材料。", role="assistant")
    upload("duplicate", b"original 0")
    upload("other-session", b"outside", sid="other")

    result, instructions = collect_batch(db, session, "请整理报销材料：叠境 202611", [])

    assert [item.id for item in result] == [item.id for item in files]
    assert "文件卡片" in instructions
    assert collect_batch(db, session, "整理报销材料需要哪些凭证？", []) == ([], None)


def test_organize_uses_explicit_start_across_text_and_stops_at_unrelated_text(db, recent_uploads):
    session, upload = recent_uploads
    upload("old", b"old")
    _message(db, session.id, "查库存")
    assert collect_batch(db, session, "整理报销材料", [])[0] == []

    _message(db, session.id, "开始收集报销材料")
    first = upload("payment", b"payment")
    _message(db, session.id, "这笔算到本月")
    second = upload("invoice", b"invoice")
    assert collect_batch(db, session, "整理报销材料", [])[0] == [first, second]


def test_organize_does_not_silently_skip_missing_historical_upload(db, recent_uploads):
    session, upload = recent_uploads
    upload("failed-download", None)
    upload("available", b"available")
    result, instructions = collect_batch(db, session, "整理报销材料", [])
    assert result == []
    assert "无法重新读取" in instructions


def test_organize_stops_at_upload_with_a_different_private_sender(db, recent_uploads):
    session, upload = recent_uploads
    upload("old", b"older")
    upload("foreign", b"other sender", sender="another-sender", user_id="another-user")
    recent = upload("recent", b"recent")
    assert collect_batch(db, session, "整理报销材料", [])[0] == [recent]


def test_organize_checks_current_sandbox_when_there_are_no_chat_attachments(db, recent_uploads):
    session, _ = recent_uploads
    attachments, instructions = collect_batch(db, session, "整理报销材料", [])
    assert attachments == []
    assert "先检查当前任务沙箱" in instructions
    assert "仅当本批原件缺失或无法读取时" in instructions
    assert "文件卡片" in instructions


@pytest.mark.parametrize(
    ("command", "has_chat_attachments"),
    [
        ("打包本批报销材料", True),
        ("整理报销材料：测试公司 202611", True),
        ("整理报销材料：使用沙箱附件", False),
    ],
)
def test_stage_and_deliver_pair_only_to_verified_private_sender(
    db, monkeypatch, tmp_path, command, has_chat_attachments,
):
    binding = ChannelBinding(id="b", tenant_id="org", channel="wecom", agent_id="finance",
                             name="Finance", status="active", config_revision=3,
                             external_account_key="account", config_json={"bot_id": "bot"})
    session = ChatSession(id="s", tenant_id="org", channel="wecom", agent_id="finance",
                          user_id="user-1", channel_binding_id="b", channel_account_key="account")
    db.add(binding)
    db.add(session)
    db.flush()
    db.add(ChannelIdentity(tenant_id="org", channel="wecom", external_account_scope=external_account_scope(db, binding),
                           external_user_id="sender", staffdeck_user_id="user-1", display_name="Sender"))
    event = ChannelInboundEvent(tenant_id="org", binding_id="b", channel="wecom", event_id="event",
                                config_revision=3, payload_json={"inbound": {"is_group": False, "from_user_id": "sender"}},
                                target_json={"to_user_id": "sender"}, status="done")
    db.add(event)
    user_metadata = {"client_turn_id": "event"}
    if has_chat_attachments:
        user_metadata["attachments"] = [{"id": "test"}]
    user = _message(db, "s", command, metadata=user_metadata)
    data = b"PK\x03\x04test"
    out = tmp_path / "outputs"
    out.mkdir()
    artifacts = []
    for name in ("Report.xlsx", "Report.zip"):
        (out / name).write_bytes(data)
        artifacts.append({"type": "workspace_file", "task_frame_id": "frame",
                          "path": "outputs/" + name, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    artifacts.append({**artifacts[0], "path": ".tmp-finance/copy.xlsx"})
    message = _message(db, "s", "结果", role="assistant",
                       metadata={"user_message_id": user.id, "harness_artifacts": artifacts})
    db.commit()
    event.payload_json = {"inbound": {"is_group": True, "from_user_id": "sender"}}
    db.add(event)
    db.flush()
    stage_files(db, binding, session, message, "event", "reply")
    assert db.exec(select(ChannelDelivery)).all() == []
    event.payload_json = {"inbound": {"is_group": False, "from_user_id": "sender"}}
    if not has_chat_attachments:
        # 同一个纯沙箱回合可以投递，已收到但下载失败的企微回合不能投递不完整包。
        event.payload_json = {"inbound": {
            "is_group": False, "from_user_id": "sender", "attachments": [{"kind": "file"}],
        }}
        _, instructions = collect_batch(db, session, command, [], inbound_event=event)
        assert "停止生成 ZIP" in instructions
        db.flush()
        stage_files(db, binding, session, message, "event", "reply")
        assert db.exec(select(ChannelDelivery)).all() == []
        event.payload_json = {"inbound": {"is_group": False, "from_user_id": "sender"}}
    db.add(event)
    db.flush()
    stage_files(db, binding, session, message, "event", "reply")
    db.flush()
    stage_files(db, binding, session, message, "event", "reply")
    db.flush()
    deliveries = db.exec(select(ChannelDelivery)).all()
    assert len(deliveries) == 2
    monkeypatch.setattr("app.core.harness_session_cleanup.harness_task_workspace_path", lambda **kw: tmp_path)
    sent = []
    adapter = SimpleNamespace(send_file=lambda binding, recipient, name, body: sent.append((recipient, name, body)))
    send_file(db, adapter, binding, session, deliveries[0])
    assert sent[0] == ("sender", "Report.xlsx", data)
    (out / "Report.xlsx").write_bytes(b"PK\x03\x04edit")
    with pytest.raises(FileDeliveryRejected):
        send_file(db, adapter, binding, session, deliveries[0])
    binding.config_revision = 4
    with pytest.raises(FileDeliveryRejected):
        send_file(db, adapter, binding, session, deliveries[1])


def test_wecom_uploads_chunks_and_sends_file_card(monkeypatch):
    seen = []

    class Client:
        async def reply(self, frame, body, command):
            assert frame["headers"]["req_id"].startswith(command)
            seen.append((command, body))
            return {"body": {"upload_id": "up", "media_id": "media"}}

        async def send_message(self, recipient, body):
            seen.append((recipient, body))

    def run(coroutine, loop):
        future = Future()
        future.set_result(asyncio.run(coroutine))
        return future

    manager = SimpleNamespace(get_stream=lambda _: (Client(), None))
    monkeypatch.setattr("app.channels.get_wecom_stream_manager", lambda: manager)
    monkeypatch.setattr("asyncio.run_coroutine_threadsafe", run)
    content = b"z" * (512 * 1024 + 10)
    WeComAdapter().send_file(SimpleNamespace(id="binding"), "sender", "报销.zip", content)
    assert seen[0][1]["total_chunks"] == 2
    assert b"".join(base64.b64decode(x[1]["base64_data"]) for x in seen[1:3]) == content
    assert seen[-1] == ("sender", {"msgtype": "file", "file": {"media_id": "media"}})
