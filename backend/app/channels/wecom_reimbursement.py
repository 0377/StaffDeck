"""企微私聊的报销材料批次与文件交付，复用会话附件和渠道投递队列。"""

from datetime import timedelta
import hashlib
import re
from pathlib import PurePosixPath

from pydantic import ValidationError
from sqlmodel import Session, select

from app.channels.attachment_bridge import channel_attachment_cache_id
from app.channels.media import MAX_CHANNEL_MEDIA_BYTES
from app.channels.service_identity import external_account_scope, find_channel_identity
from app.db.models import ChannelDelivery, ChannelInboundEvent, ChatSession, Message, utc_now
from app.harness.artifacts import HarnessArtifactAccessError, normalize_harness_artifact_path, open_harness_artifact
from app.session.attachment_store import read_staged_chat_attachment
from app.session.session_schema import ChatAttachmentRead

BATCH_START = "开始收集报销材料"
BATCH_PACK = "打包本批报销材料"
NATURAL_PACK = re.compile(
    r"^(?:请\s*)?(?:(?:帮我|麻烦)\s*)?(?:整理|打包)(?:本批|这批|本次)?报销材料"
    r"(?=$|[\s：:，,。；;、（(])"
)
FILES_KIND = "wecom_reimbursement_file"
_FILES_BLOCKED = "reimbursement_files_blocked"
_DELIVERY_INSTRUCTIONS = (
    "请把同名 XLSX 和 ZIP 放在 outputs/，ZIP 内须保留每份有效凭证的原始字节。"
    "回复汇总金额并提示文件将以本私聊里的文件卡片交付，勿发送外链、内部路径或调用业务写入。"
)


def _is_pack_request(text: str) -> bool:
    """入口与出站使用同一打包意图，区分用户指令和报销材料咨询。"""
    return text.startswith(BATCH_PACK) or NATURAL_PACK.match(text) is not None


def _recent_uploads(
    db: Session, session: ChatSession, rows: list[Message], *, started: bool,
) -> list[ChatAttachmentRead] | None:
    """从当前私聊入站事件恢复原件，未显式开批时以最近一组连续上传为准。"""
    sender = (session.channel_target_json or {}).get("to_user_id")
    if not sender or not session.user_id or not session.channel_binding_id or not rows:
        return []
    # 通过本会话固定的渠道绑定查询事件，不能把历史打包消息携带的附件当成上传。
    event_ids = [(row.metadata_json or {}).get("client_turn_id") for row in rows]
    events = {event.event_id: event for event in db.exec(select(ChannelInboundEvent).where(
        ChannelInboundEvent.tenant_id == session.tenant_id,
        ChannelInboundEvent.binding_id == session.channel_binding_id,
        ChannelInboundEvent.channel == "wecom",
        ChannelInboundEvent.event_id.in_([key for key in event_ids if isinstance(key, str)]),
    ))}
    uploads = []
    for row, event_id in zip(rows, event_ids):
        event = events.get(event_id) if isinstance(event_id, str) else None
        inbound = ((event.payload_json or {}).get("inbound") or {}) if event else {}
        if event and (inbound.get("is_group") is not False
                      or inbound.get("from_user_id") != sender
                      or (event.target_json or {}).get("to_user_id") != sender):
            break
        count = len(inbound.get("attachments") or ())
        if not count:
            if not started:
                break
            continue
        try:
            parts = [ChatAttachmentRead.model_validate(raw)
                     for raw in (row.metadata_json or {}).get("attachments") or ()]
        except ValidationError:
            return None
        expected = {channel_attachment_cache_id(
            tenant_id=session.tenant_id, user_id=session.user_id,
            binding_id=session.channel_binding_id, event_id=event_id, index=index,
        ) for index in range(1, count + 1)}
        if len(parts) != count or {part.id for part in parts} != expected:
            # 入站收到了附件但暂存不完整，整批提示补传，避免交付缺原件的正式 ZIP。
            return None
        uploads.append(parts)
    return [part for parts in reversed(uploads) for part in parts]


def collect_batch(
    db, session, text, current, *, inbound_event: ChannelInboundEvent | None = None,
):
    """挂载本批暂存文件，或让整理回合使用当前任务沙箱已有的原件。"""
    if text.startswith(BATCH_START):
        return current, (
            "用户刚开始一个新的报销材料批次。请确认可以分条发图片和文件，"
            "收齐后发送「打包本批报销材料」。当前只收集材料，不生成文件或发起申报。"
        )
    if not _is_pack_request(text):
        return current, None
    implicit = not text.startswith(BATCH_PACK)
    rows = db.exec(select(Message).where(
        Message.tenant_id == session.tenant_id, Message.session_id == session.id,
        Message.created_at >= utc_now() - timedelta(hours=24),
    ).order_by(Message.created_at.desc(), Message.id.desc()).limit(100)).all()
    previous = []
    batch_rows = []
    started = False
    for row in rows:
        if row.role != "user":
            continue
        previous_text = row.content.strip()
        if implicit and _is_pack_request(previous_text):
            break
        started = previous_text.startswith(BATCH_START)
        batch_rows.append(row)
        if started:
            break

    if implicit:
        previous = _recent_uploads(db, session, batch_rows, started=started)
    elif started:
        # 保留显式批次的重试语义，能从本次开启点重取同批原件。
        for row in batch_rows:
            metadata = row.metadata_json or {}
            if metadata.get("client_turn_id"):
                for raw in metadata.get("attachments") or ():
                    try:
                        previous.append(ChatAttachmentRead.model_validate(raw))
                    except ValidationError:
                        continue
        previous.reverse()

    selected = {}
    event_payload = (inbound_event.payload_json or {}) if inbound_event is not None else {}
    inbound = event_payload.get("inbound") or {}
    unreadable = previous is None or len(inbound.get("attachments") or ()) > len(current)
    for item in (previous or []) + current:
        digest = item.sha256
        if digest in selected:
            continue
        if not digest or not 0 < item.size <= MAX_CHANNEL_MEDIA_BYTES or read_staged_chat_attachment(
            item, tenant_id=session.tenant_id, user_id=session.user_id,
        ) is None:
            unreadable = True
            continue
        selected[digest] = item
    if inbound_event is not None and bool(event_payload.get(_FILES_BLOCKED)) != unreadable:
        # 持久化本次已知的收件失败，出站从同一可信事件核对，避免投递缺原件的包。
        inbound_event.payload_json = {**event_payload, _FILES_BLOCKED: unreadable}
        db.add(inbound_event)
    if unreadable:
        return [], "本批有附件无法重新读取。请提示用户补传并停止生成 ZIP，不使用会话记忆补猜。"
    if not selected:
        if implicit:
            return [], (
                "请先检查当前任务沙箱中属于本批的原件，包括 attachments/ 或用户指定的工作区内文件。"
                "仅当本批原件缺失或无法读取时提示补传，并停止生成正式 ZIP。"
                + _DELIVERY_INSTRUCTIONS
            )
        return [], "本批没有可读取的附件。请提示先发送「开始收集报销材料」，再上传文件并请求打包。不要生成文件。"
    return list(selected.values()), (
        "本轮已挂载同一私聊内本批的附件。可合并当前任务沙箱中已确认属于本批的原件，按 SHA-256 去重。"
        + _DELIVERY_INSTRUCTIONS
    )


def _artifact_pairs(metadata):
    """只接受本轮运行时发布的 outputs/ 下同名工作簿和 ZIP。"""
    if metadata.get("runtime_error_code"):
        return []
    pairs = {}
    for item in metadata.get("harness_artifacts") or ():
        if not isinstance(item, dict) or item.get("type") != "workspace_file":
            continue
        try:
            path = PurePosixPath(normalize_harness_artifact_path(item.get("path")))
        except HarnessArtifactAccessError:
            continue
        if path.parent.as_posix() != "outputs" or path.name.startswith("."):
            continue
        if path.suffix.lower() not in {".zip", ".xlsx"}:
            continue
        frame = item.get("task_frame_id")
        digest = item.get("sha256")
        size = item.get("size")
        if not frame or not isinstance(digest, str) or not re.fullmatch("[a-f0-9]{64}", digest):
            continue
        if not isinstance(size, int) or not 0 < size <= MAX_CHANNEL_MEDIA_BYTES:
            continue
        pairs.setdefault((frame, path.stem), {})[path.suffix.lower()] = {**item, "path": path.as_posix()}
    return [pair for pair in pairs.values() if pair.keys() == {".zip", ".xlsx"}]


def _private_origin(db, binding, session, event_id):
    if not event_id or binding.channel != "wecom" or binding.team_id or not session.user_id:
        return None
    event = db.exec(select(ChannelInboundEvent).where(
        ChannelInboundEvent.tenant_id == session.tenant_id,
        ChannelInboundEvent.binding_id == binding.id,
        ChannelInboundEvent.event_id == event_id,
    )).first()
    if not event or event.config_revision != binding.config_revision:
        return None
    inbound = (event.payload_json or {}).get("inbound") or {}
    target = event.target_json or {}
    sender = inbound.get("from_user_id")
    frame = inbound.get("raw") or {}
    if ((frame.get("body") or {}).get("chattype") == "group"
            or inbound.get("is_group") is not False or not sender or target.get("to_user_id") != sender):
        return None
    mapped = find_channel_identity(db, session.tenant_id, "wecom", sender, external_account_scope(db, binding))
    if not mapped or mapped.staffdeck_user_id != session.user_id:
        return None
    return event, sender


def stage_files(db, binding, session, message, client_turn_id, reply_key):
    metadata = message.metadata_json or {}
    user_message_id = metadata.get("user_message_id")
    user_message = db.get(Message, user_message_id) if user_message_id else None
    if (not user_message or user_message.role != "user" or user_message.session_id != session.id
            or user_message.tenant_id != session.tenant_id):
        return
    user_metadata = user_message.metadata_json or {}
    command = user_message.content.strip()
    if (not _is_pack_request(command) or user_metadata.get("client_turn_id") != client_turn_id
            or (command.startswith(BATCH_PACK) and not user_metadata.get("attachments"))):
        return
    origin = _private_origin(db, binding, session, client_turn_id)
    if origin is None:
        return
    event, recipient = origin
    # 普通整理可以只用沙箱原件。已知收件失败的回合仍不能投递正式产物。
    if (event.payload_json or {}).get(_FILES_BLOCKED):
        return
    for pair in _artifact_pairs(metadata):
        for item in (pair[".xlsx"], pair[".zip"]):
            identity = hashlib.sha256((str(item["task_frame_id"]) + ":" + item["path"]).encode()).hexdigest()
            key = f"{reply_key}:file:{identity}"
            if db.exec(select(ChannelDelivery.id).where(ChannelDelivery.idempotency_key == key)).first():
                continue
            db.add(ChannelDelivery(
                tenant_id=session.tenant_id, binding_id=binding.id, session_id=session.id,
                message_id=message.id, target_json={"to_user_id": recipient, "event_id": event.event_id,
                    "frame": item["task_frame_id"], "path": item["path"]},
                kind=FILES_KIND, text="", next_attempt_at=utc_now(), idempotency_key=key,
            ))


class FileDeliveryRejected(RuntimeError):
    retryable = False


def stage_failure_notice(db, binding, session, delivery):
    origin = _private_origin(db, binding, session, (delivery.target_json or {}).get("event_id"))
    if origin is None:
        return
    key = f"wecom-reimbursement-failed:{delivery.message_id}"
    if db.exec(select(ChannelDelivery.id).where(ChannelDelivery.idempotency_key == key)).first():
        return
    db.add(ChannelDelivery(
        tenant_id=session.tenant_id, binding_id=binding.id, session_id=session.id,
        message_id=delivery.message_id, target_json=dict(origin[0].target_json or {}),
        kind="reply", text=(
            "至少一份报销文件的送达未获确认。请检查本私聊的文件卡片。"
            "已开启显式批次时可重发「打包本批报销材料」。"
            "原件仍在当前任务沙箱时可直接重发「整理报销材料」，缺原件时请先补传。"
        ),
        next_attempt_at=utc_now(), idempotency_key=key,
    ))
    db.commit()


def send_file(db, adapter, binding, session, delivery):
    """回传生成文件前按当前绑定、发送者、发布记录和 SHA-256 重新核验。"""
    from app.core.harness_session_cleanup import harness_task_workspace_path

    target = delivery.target_json or {}
    origin = _private_origin(db, binding, session, target.get("event_id"))
    message = db.get(Message, delivery.message_id)
    if (origin is None or origin[1] != target.get("to_user_id") or not message
            or message.role != "assistant" or message.session_id != session.id
            or message.tenant_id != session.tenant_id):
        raise FileDeliveryRejected("企微文件投递的会话或身份已失效")
    item = next((a for pair in _artifact_pairs(message.metadata_json or {}) for a in pair.values()
                 if (a["task_frame_id"], a["path"]) == (target.get("frame"), target.get("path"))), None)
    if item is None:
        raise FileDeliveryRejected("报销文件已不在本轮发布清单中")
    try:
        workspace = harness_task_workspace_path(tenant_id=session.tenant_id, session_id=session.id,
                                                task_frame_id=item["task_frame_id"], db=db)
        opened = open_harness_artifact(workspace, item["path"])
        try:
            if opened.size != item["size"]:
                raise FileDeliveryRejected("报销文件大小已变化")
            data = b"".join(opened.iter_bytes())
        finally:
            opened.close()
    except (HarnessArtifactAccessError, OSError):
        raise FileDeliveryRejected("报销文件已不可读取") from None
    if hashlib.sha256(data).hexdigest() != item["sha256"] or not data.startswith(b"PK\x03\x04"):
        raise FileDeliveryRejected("报销文件完整性校验失败")
    adapter.send_file(binding, origin[1], PurePosixPath(item["path"]).name, data)
