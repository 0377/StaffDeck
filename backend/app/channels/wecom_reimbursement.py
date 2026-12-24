"""企微私聊的报销材料批次与文件交付，复用会话附件和渠道投递队列。"""

from datetime import timedelta
import hashlib
from io import BytesIO
import re
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile
from zlib import error as ZlibError

from pydantic import ValidationError
from sqlalchemy import delete
from sqlmodel import Session, select

from app.channels.attachment_bridge import channel_attachment_cache_id
from app.channels.media import MAX_CHANNEL_MEDIA_BYTES
from app.channels.service_identity import external_account_scope, find_channel_identity
from app.db.models import (
    ChannelDelivery, ChannelInboundEvent, ChatSession, HarnessInvocationRecord, HarnessRunRecord,
    Message, utc_now,
)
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
RECEIPT_KIND = "wecom_reimbursement_receipt"
# KR 财务的稳定员工标识，不能按可编辑的名称或含“财务”的消息判断。
FINANCE_AGENT_ID = "agent_f2828efc2a2a476d"
_RECEIPT_DELAY = timedelta(seconds=10)
_FILES_BLOCKED = "reimbursement_files_blocked"
_UPLOAD_RECEIPT = "reimbursement_upload_receipt"
_INCOMPLETE_INSTRUCTIONS = (
    "本批有附件无法重新读取。请提示用户补传并停止生成 ZIP，不使用会话记忆补猜。"
)
_DELIVERY_INSTRUCTIONS = (
    "请把同名 XLSX 和 ZIP 放在 outputs/，ZIP 内须保留每份有效凭证的原始字节。"
    "回复汇总金额并提示文件将以本私聊里的文件卡片交付，勿发送外链、内部路径或调用业务写入。"
)


def _is_pack_request(text: str) -> bool:
    """识别开启打包的用户指令，区分报销材料咨询。"""
    return text.startswith(BATCH_PACK) or NATURAL_PACK.match(text) is not None


def pending_private_events(binding_id, sender):
    """同一私聊可能同时被 SDK 工作线程和持久化队列领取，按入站顺序收件。"""
    return select(ChannelInboundEvent.id).where(
        ChannelInboundEvent.binding_id == binding_id,
        ChannelInboundEvent.channel == "wecom",
        ChannelInboundEvent.status.in_(("received", "processing")),
        ChannelInboundEvent.target_json["to_user_id"].as_string() == sender,
    ).limit(1)


def _explicit_batch_open(db, session):
    """只回看本会话的批次指令，打包后新上传恢复普通收件回执。"""
    texts = db.exec(select(Message.content).where(
        Message.tenant_id == session.tenant_id, Message.session_id == session.id,
        Message.role == "user", Message.created_at >= utc_now() - timedelta(hours=24),
    ).order_by(Message.created_at.desc(), Message.id.desc()).limit(100))
    for text in texts:
        if _is_pack_request(text.strip()):
            return False
        if text.strip().startswith(BATCH_START):
            return True
    return False


def _take_pending_receipt(db, session):
    """仅合并尚未领取的回执，已在发送中的记录仍由投递线程负责。"""
    pending = db.exec(select(ChannelDelivery).where(
        ChannelDelivery.binding_id == session.channel_binding_id,
        ChannelDelivery.session_id == session.id,
        ChannelDelivery.kind == RECEIPT_KIND, ChannelDelivery.status == "pending",
    )).first()
    if not pending:
        return {}
    target = pending.target_json
    removed = db.exec(delete(ChannelDelivery).where(
        ChannelDelivery.id == pending.id, ChannelDelivery.status == "pending",
    ))
    return target if removed.rowcount else {}


def stage_finance_upload(db, session, event, inbound, attachments):
    """纯附件只留原件与消息，返回 True 时本次无需模型、思考流或业务委托。"""
    if inbound.text.strip() or not inbound.attachments:
        # 用户已发下一条文字，后续由正式答复接管，避免又发“请整理”。
        if _take_pending_receipt(db, session):
            db.commit()
        return False

    # 同一消息内的重复文件也要保留各自的暂存 ID，打包重读时才按摘要去重。
    by_id = {part.id: part for part in attachments}
    valid, failed = [], []
    for index, descriptor in enumerate(inbound.attachments, 1):
        key = channel_attachment_cache_id(
            tenant_id=session.tenant_id, user_id=session.user_id,
            binding_id=event.binding_id, event_id=event.event_id, index=index,
        )
        part = by_id.get(key)
        if part and _verified_parts(session, [part])[0]:
            valid.append(part)
        else:
            # 只在原私聊展示短文件名，不回显下载地址和渠道凭据。
            name = " ".join((descriptor.filename or "").split())[:48]
            failed.append(name if name and "://" not in name else f"第 {index} 个附件")
    _record_receipt(db, event, valid, len(failed))
    explicit = _explicit_batch_open(db, session)
    previous = _take_pending_receipt(db, session)
    now = utc_now()
    session.updated_at = now
    db.add(Message(
        tenant_id=session.tenant_id, session_id=session.id, role="user",
        content="上传报销材料", created_at=now,
        metadata_json={
            "client_turn_id": event.event_id,
            "finance_upload": True,
            "attachments": [
                part.model_dump(exclude={"data_url", "text", "preview"}) for part in valid
            ],
        },
    ))
    count = previous.get("received_count", 0) + len(valid)
    missing = previous.get("missing_count", 0) + len(failed)
    if explicit and not missing:
        return True
    names = (previous.get("missing_names", []) + failed)[:5]
    text = f"已收到 {count} 份材料。"
    if missing:
        suffix = "等文件" if missing > len(names) else ""
        text += f"有 {missing} 份未能读取，请补传{'、'.join(names)}{suffix}。"
    else:
        text += "可继续补充，或发送「整理报销材料」。"
    db.add(ChannelDelivery(
        tenant_id=session.tenant_id, binding_id=event.binding_id, session_id=session.id,
        kind=RECEIPT_KIND, status="pending", text=text,
        target_json={**event.target_json, "source_event": event.event_id,
                     "received_count": count, "missing_count": missing, "missing_names": names},
        idempotency_key=f"finance-receipt:{event.id}",
        created_at=now, updated_at=now, next_attempt_at=now + _RECEIPT_DELAY,
    ))
    return True


def _recent_uploads(
    db: Session, session: ChatSession, rows: list[Message], *, started: bool,
) -> tuple[list[ChatAttachmentRead], int]:
    """从当前私聊入站事件恢复原件，未显式开批时以最近一组连续上传为准。"""
    sender = (session.channel_target_json or {}).get("to_user_id")
    if not sender or not session.user_id or not session.channel_binding_id or not rows:
        return [], 0
    # 通过本会话固定的渠道绑定查询事件，不能把历史打包消息携带的附件当成上传。
    event_ids = [(row.metadata_json or {}).get("client_turn_id") for row in rows]
    events = {event.event_id: event for event in db.exec(select(ChannelInboundEvent).where(
        ChannelInboundEvent.tenant_id == session.tenant_id,
        ChannelInboundEvent.binding_id == session.channel_binding_id,
        ChannelInboundEvent.channel == "wecom",
        ChannelInboundEvent.event_id.in_([key for key in event_ids if isinstance(key, str)]),
    ))}
    uploads = []
    missing = 0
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
        expected = {channel_attachment_cache_id(
            tenant_id=session.tenant_id, user_id=session.user_id,
            binding_id=session.channel_binding_id, event_id=event_id, index=index,
        ) for index in range(1, count + 1)}
        parts = {}
        for raw in (row.metadata_json or {}).get("attachments") or ():
            try:
                part = ChatAttachmentRead.model_validate(raw)
            except ValidationError:
                continue
            if part.id in expected:
                parts[part.id] = part
        missing += count - len(parts)
        uploads.append(list(parts.values()))
    return [part for parts in reversed(uploads) for part in parts], missing


def _verified_parts(session, parts):
    """只登记字节可读且摘要一致的本人暂存文件，重复原件按摘要计一次。"""
    selected = {}
    invalid = 0
    for item in parts:
        digest = item.sha256
        if digest in selected:
            continue
        if not digest or not 0 < item.size <= MAX_CHANNEL_MEDIA_BYTES or read_staged_chat_attachment(
            item, tenant_id=session.tenant_id, user_id=session.user_id,
        ) is None:
            invalid += 1
            continue
        selected[digest] = item
    return list(selected.values()), invalid


def _record_receipt(db, event, parts, missing):
    if event is None:
        return
    payload = dict(event.payload_json or {})
    if parts or missing:
        payload[_UPLOAD_RECEIPT] = {
            "missing": missing, "originals": {item.sha256: item.size for item in parts},
        }
    else:
        payload.pop(_UPLOAD_RECEIPT, None)
    if missing:
        payload[_FILES_BLOCKED] = True
    else:
        payload.pop(_FILES_BLOCKED, None)
    if payload != event.payload_json:
        event.payload_json = payload
        db.add(event)


def collect_batch(
    db, session, text, current, *, inbound_event: ChannelInboundEvent | None = None,
    finance_private: bool = False,
):
    """挂载本批暂存文件，或让整理回合使用当前任务沙箱已有的原件。"""
    payload = (inbound_event.payload_json or {}) if inbound_event is not None else {}
    declared = len((payload.get("inbound") or {}).get("attachments") or ())
    missing = max(0, declared - len(current))
    if not _is_pack_request(text):
        follow_up = finance_private and not declared and not current and not text.startswith(BATCH_START)
        if follow_up:
            # 先传票据、再单独提问或确认补件时，原件尚未进入任务沙箱。
            # 只带上紧邻本轮、尚未回答的连续上传，不能跨越其他用户指令。
            recent = []
            for row in db.exec(select(Message).where(
                Message.tenant_id == session.tenant_id, Message.session_id == session.id,
                Message.role == "user", Message.created_at >= utc_now() - timedelta(hours=24),
            ).order_by(Message.created_at.desc(), Message.id.desc()).limit(100)):
                if not (row.metadata_json or {}).get("finance_upload"):
                    break
                recent.append(row)
            current, missing = _recent_uploads(db, session, recent, started=False)
        verify = declared or follow_up
        parts, invalid = _verified_parts(session, current) if verify else (current, 0)
        _record_receipt(db, inbound_event, parts if verify else [], missing + invalid)
        if missing or invalid:
            return parts, "本轮有附件未能读取。请说明缺口，提示补传，避免声称文件已收齐。"
        if text.startswith(BATCH_START):
            return current, (
                "用户刚开始一个新的报销材料批次。请确认可以分条发图片和文件，"
                "收齐后发送「打包本批报销材料」。当前只收集材料，不生成文件或发起申报。"
            )
        return parts if follow_up else current, None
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

    if implicit or (started and getattr(session, "channel_binding_id", None)):
        previous, historical_missing = _recent_uploads(db, session, batch_rows, started=started)
        missing += historical_missing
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

    selected, invalid = _verified_parts(session, previous + current)
    missing += invalid
    _record_receipt(db, inbound_event, selected, missing)
    if missing:
        # 其余原件仍留在同一任务沙箱，补传时只需要补齐缺件。
        return selected, _INCOMPLETE_INSTRUCTIONS
    if not selected:
        if implicit:
            return [], (
                "请先检查当前任务沙箱中属于本批的原件，包括 attachments/ 或用户指定的工作区内文件。"
                "仅当本批原件缺失或无法读取时提示补传，并停止生成正式 ZIP。"
                + _DELIVERY_INSTRUCTIONS
            )
        return [], "本批没有可读取的附件。请提示先发送「开始收集报销材料」，再上传文件并请求打包。不要生成文件。"
    return selected, (
        "本轮已挂载同一私聊内本批的附件。可合并当前任务沙箱中已确认属于本批的原件，按 SHA-256 去重。"
        + _DELIVERY_INSTRUCTIONS
    )


def _artifact_key(frame, item):
    return frame, item.get("path"), item.get("sha256")


def _delivery_request(binding, session, command):
    """仅扩展财务私聊明确要求交付的回合，咨询、否定及指定他人收件不自动投递。"""
    if binding.agent_id != FINANCE_AGENT_ID or session.agent_id != FINANCE_AGENT_ID:
        return None
    if re.search(r"不要|不必|不用|无需|别发|不发|禁止|暂不|如何|怎么|能否|是否|发给(?!我)|转发", command):
        return None
    if re.search(r"打包|材料包|压缩包|\bzip\b", command, re.I):
        if re.search(r"报销|发票|凭证|票据|材料|xlsx", command, re.I) and re.search(
            r"请.{0,12}打包|可以打包|直接打包|整理.{0,12}材料包|发给我|交付|发送|回传|文件卡片", command
        ):
            return "package"
        return None
    if re.search(r"台账|工作簿|xlsx|excel", command, re.I) and re.search(
        r"发给我|发我|发到本.{0,3}聊|交付|回传|补发|重发|发送|发回来", command
    ):
        return "workbook"
    return None


def _artifact_pairs(metadata, stale=(), *, workbook=False):
    """只接受 outputs/ 下同名正式包，单表请求只允许唯一的工作簿。"""
    frame_ids = metadata.get("task_frame_ids")
    if metadata.get("runtime_error_code") or not isinstance(frame_ids, list) or not frame_ids:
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
        # 助手回复同时展示同会话历史产物，文件投递只采纳本轮的任务帧。
        if (
            frame not in frame_ids
            or not isinstance(digest, str)
            or not re.fullmatch("[a-f0-9]{64}", digest)
        ):
            continue
        if not isinstance(size, int) or not 0 < size <= MAX_CHANNEL_MEDIA_BYTES:
            continue
        if _artifact_key(frame, item) in stale:
            continue
        pairs.setdefault((frame, path.stem), {})[path.suffix.lower()] = {**item, "path": path.as_posix()}
    if workbook:
        books = [{".xlsx": pair[".xlsx"]} for pair in pairs.values() if ".xlsx" in pair]
        return books if len(books) == 1 else []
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


def _prior_runs(db, session, user_message, frames):
    return db.exec(
        select(HarnessRunRecord, Message)
        .join(Message, Message.id == HarnessRunRecord.source_turn_id)
        .where(
            HarnessRunRecord.tenant_id == session.tenant_id,
            HarnessRunRecord.session_id == session.id,
            HarnessRunRecord.task_id.in_(frames),
            Message.tenant_id == session.tenant_id,
            Message.session_id == session.id,
            Message.role == "user",
            Message.id != user_message.id,
            Message.created_at <= user_message.created_at,
        )
        .order_by(HarnessRunRecord.created_at.desc(), HarnessRunRecord.id.desc())
    ).all()


def _completed_runs(db, session, turn_id, frames):
    return db.exec(select(HarnessRunRecord).where(
        HarnessRunRecord.tenant_id == session.tenant_id,
        HarnessRunRecord.session_id == session.id,
        HarnessRunRecord.source_turn_id == turn_id,
        HarnessRunRecord.task_id.in_(frames),
        HarnessRunRecord.status == "completed",
    ).order_by(HarnessRunRecord.created_at, HarnessRunRecord.id)).all()


def _fresh_artifact_pairs(db, session, metadata, runs, previous_runs, *, workbook=False):
    """检查点保留同一任务的旧产物，只有本轮生成或显式重新发布的文件可以组成正式包。"""
    stale = {
        _artifact_key(run.task_id, item)
        for run, _ in previous_runs
        for item in (run.result_json or {}).get("artifacts") or ()
        if isinstance(item, dict) and isinstance(item.get("path"), str)
        and isinstance(item.get("sha256"), str) and item.get("task_frame_id") == run.task_id
    }
    if stale:
        current = {run.id: run.task_id for run in runs}
        for call in db.exec(select(HarnessInvocationRecord).where(
            HarnessInvocationRecord.tenant_id == session.tenant_id,
            HarnessInvocationRecord.session_id == session.id,
            HarnessInvocationRecord.run_id.in_(current),
            HarnessInvocationRecord.tool_name == "sandbox:sandbox.execute/v1",
            HarnessInvocationRecord.status == "completed",
            HarnessInvocationRecord.replayed_from_invocation_id.is_(None),
        )):
            if (call.arguments_json or {}).get("tool") != "publish_artifact" or (
                (call.result_json or {}).get("success") is not True
            ):
                continue
            data = (call.result_json or {}).get("data") or {}
            if isinstance(data.get("path"), str) and isinstance(data.get("sha256"), str):
                stale.discard(_artifact_key(current[call.run_id], data))
    # 回复的产物视图按路径合并，可能只保留了检查点中的旧版本。
    # 同一路径被重做时，以本轮运行明细中的末次产物为准。
    artifacts = list(metadata.get("harness_artifacts") or ())
    artifacts.extend(
        item for run in runs for item in (run.result_json or {}).get("artifacts") or ()
        if isinstance(item, dict) and item.get("task_frame_id") == run.task_id
    )
    return _artifact_pairs({**metadata, "harness_artifacts": artifacts}, stale, workbook=workbook)


def _resumed_originals(db, binding, session, origin, previous_runs):
    """按同一任务、同一发送方的回执核销缺件，重复字节只算一次。"""
    events = [origin[0]]
    seen = set()
    for _, message in previous_runs:
        if message.id in seen:
            continue
        seen.add(message.id)
        command = message.content.strip()
        metadata = message.metadata_json or {}
        source = _private_origin(db, binding, session, metadata.get("client_turn_id"))
        if source is None or source[1] != origin[1]:
            if _is_pack_request(command):
                return None
            continue
        events.append(source[0])
        if _is_pack_request(command):
            if (command.startswith(BATCH_PACK) and not metadata.get("attachments")
                    and not (source[0].payload_json or {}).get(_FILES_BLOCKED)):
                return None
            break
    else:
        return None

    known = set()
    required = {}
    missing = 0
    for event in reversed(events):
        payload = event.payload_json or {}
        receipt = payload.get(_UPLOAD_RECEIPT)
        if not receipt:
            if payload.get(_FILES_BLOCKED):
                # 旧版本只记失败状态，无法安全推定当时缺了几份。
                return None
            continue
        originals = receipt["originals"]
        for digest, size in originals.items():
            if missing and digest not in known:
                required[digest] = size
                missing -= 1
        known.update(originals)
        if receipt["missing"]:
            missing += receipt["missing"]
            required.update(originals)
    return required if missing == 0 else None


def _archives_cover_originals(db, session, pairs, required):
    """补传恢复投递前，确认本轮 ZIP 实际包含已核验的原件字节。"""
    remaining = dict(required)
    # 只解压可能匹配的项，校验读取量按需要证明的原件大小计。
    remaining_budget = sum(remaining.values()) + MAX_CHANNEL_MEDIA_BYTES
    try:
        for pair in pairs:
            data = _verified_artifact_bytes(db, session, pair[".zip"])
            with ZipFile(BytesIO(data)) as archive:
                for member in archive.infolist():
                    if member.is_dir() or member.file_size not in remaining.values():
                        continue
                    remaining_budget -= member.file_size
                    if remaining_budget < 0:
                        return False
                    with archive.open(member) as entry:
                        digest = hashlib.file_digest(entry, "sha256").hexdigest()
                    remaining.pop(digest, None)
                    if not remaining:
                        return True
    except (BadZipFile, EOFError, OSError, RuntimeError, ValueError, ZlibError):
        return False
    return not remaining


def stage_files(db, binding, session, message, client_turn_id, reply_key):
    metadata = message.metadata_json or {}
    user_message_id = metadata.get("user_message_id")
    user_message = db.get(Message, user_message_id) if user_message_id else None
    if (not user_message or user_message.role != "user" or user_message.session_id != session.id
            or user_message.tenant_id != session.tenant_id):
        return
    user_metadata = user_message.metadata_json or {}
    command = user_message.content.strip()
    if (user_metadata.get("client_turn_id") != client_turn_id or command.startswith(BATCH_START)
            or (command.startswith(BATCH_PACK) and not user_metadata.get("attachments"))):
        return
    frame_ids = metadata.get("task_frame_ids")
    if metadata.get("runtime_error_code") or not isinstance(frame_ids, list) or not frame_ids:
        return
    origin = _private_origin(db, binding, session, client_turn_id)
    if origin is None:
        return
    event, recipient = origin
    # 普通整理可以只用沙箱原件。已知收件失败的回合仍不能投递正式产物。
    if (event.payload_json or {}).get(_FILES_BLOCKED):
        return
    runs = _completed_runs(db, session, user_message.id, frame_ids)
    frames = {run.task_id for run in runs}
    if not frames:
        return
    history = _prior_runs(db, session, user_message, frames)
    request = _delivery_request(binding, session, command)
    # 已有打包任务的续办必须继续核销缺件，不凭“发给我”绕过原件校验。
    if request == "package" and any(_is_pack_request(row.content.strip()) for _, row in history):
        request = None
    pairs = _fresh_artifact_pairs(db, session, metadata, runs, history, workbook=request == "workbook")
    if not pairs:
        if request:
            key = f"{reply_key}:file:unavailable"
            if not db.exec(select(ChannelDelivery.id).where(ChannelDelivery.idempotency_key == key)).first():
                db.add(ChannelDelivery(
                    tenant_id=session.tenant_id, binding_id=binding.id, session_id=session.id,
                    message_id=message.id, target_json=dict(event.target_json or {}), kind="reply",
                    text="本轮未找到可投递的文件。请重新生成一份台账，或整理同名的工作簿和压缩包。",
                    next_attempt_at=utc_now(), idempotency_key=key,
                ))
        return
    if request == "workbook" and any(_is_pack_request(row.content.strip()) for _, row in history):
        # 单表请求不顺带发送 ZIP，原打包任务若仍缺件则保持阻断。
        for frame in frames.copy():
            prior = [(run, row) for run, row in history if run.task_id == frame]
            if any(_is_pack_request(row.content.strip()) for _, row in prior):
                required = _resumed_originals(db, binding, session, origin, prior)
                if required is None or required:
                    frames.remove(frame)
    if not request and not _is_pack_request(command):
        # 普通确认可以沿原任务续跑。此前缺件时同时验证补传回执与实际 ZIP。
        for frame in frames.copy():
            required = _resumed_originals(
                db, binding, session, origin, [(run, row) for run, row in history if run.task_id == frame],
            )
            if required is None or (required and not _archives_cover_originals(
                db, session, [pair for pair in pairs if pair[".zip"]["task_frame_id"] == frame], required,
            )):
                frames.remove(frame)
    for pair in pairs:
        if pair[".xlsx"]["task_frame_id"] not in frames:
            continue
        for extension in (".xlsx", ".zip"):
            if extension not in pair:
                continue
            item = pair[extension]
            identity = hashlib.sha256((str(item["task_frame_id"]) + ":" + item["path"]).encode()).hexdigest()
            key = f"{reply_key}:file:{identity}"
            if db.exec(select(ChannelDelivery.id).where(ChannelDelivery.idempotency_key == key)).first():
                continue
            db.add(ChannelDelivery(
                tenant_id=session.tenant_id, binding_id=binding.id, session_id=session.id,
                message_id=message.id, target_json={"to_user_id": recipient, "event_id": event.event_id,
                    "frame": item["task_frame_id"], "path": item["path"], "sha256": item["sha256"]},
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
    target = delivery.target_json or {}
    origin = _private_origin(db, binding, session, target.get("event_id"))
    message = db.get(Message, delivery.message_id)
    if (origin is None or origin[1] != target.get("to_user_id") or not message
            or message.role != "assistant" or message.session_id != session.id
            or message.tenant_id != session.tenant_id):
        raise FileDeliveryRejected("企微文件投递的会话或身份已失效")
    metadata = message.metadata_json or {}
    user_message_id = metadata.get("user_message_id")
    user_message = db.get(Message, user_message_id) if user_message_id else None
    if (not user_message or user_message.role != "user" or user_message.session_id != session.id
            or user_message.tenant_id != session.tenant_id
            or (user_message.metadata_json or {}).get("client_turn_id") != target.get("event_id")
            or (origin[0].payload_json or {}).get(_FILES_BLOCKED)):
        raise FileDeliveryRejected("报销文件已不在本轮发布清单中")
    runs = _completed_runs(db, session, user_message.id, [target.get("frame")])
    history = _prior_runs(db, session, user_message, {run.task_id for run in runs}) if runs else []
    workbook = _delivery_request(binding, session, user_message.content.strip()) == "workbook"
    pairs = _fresh_artifact_pairs(db, session, metadata, runs, history, workbook=workbook) if runs else []
    item = next((a for pair in pairs for a in pair.values()
                 if (a["task_frame_id"], a["path"]) == (target.get("frame"), target.get("path"))), None)
    if item is None or (target.get("sha256") and target["sha256"] != item["sha256"]):
        raise FileDeliveryRejected("报销文件已不在本轮发布清单中")
    data = _verified_artifact_bytes(db, session, item)
    adapter.send_file(binding, origin[1], PurePosixPath(item["path"]).name, data)


def _verified_artifact_bytes(db, session, item):
    """补件核验和实际发送共用文件读取与摘要校验，防止检查后文件被替换。"""
    from app.core.harness_session_cleanup import harness_task_workspace_path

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
    return data
