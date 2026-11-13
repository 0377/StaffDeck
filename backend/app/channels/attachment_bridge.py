from __future__ import annotations

import hashlib
import json
import logging
import mimetypes
from typing import Any

from app.channels.adapters.base import ChannelInbound
from app.channels.media import (
    MAX_CHANNEL_MEDIA_BYTES,
    filename_with_extension,
    normalize_image_media,
)
from app.db.models import ChannelBinding
from app.session.session_schema import ChatAttachmentRead

logger = logging.getLogger(__name__)


def channel_attachment_cache_id(
    *, tenant_id: str, user_id: str, binding_id: str, event_id: str, index: int
) -> str:
    """附件缓存按本人、渠道绑定、入站消息及序号隔离，不依赖临时签名下载地址。"""
    identity = json.dumps([tenant_id, user_id, binding_id, event_id, index], separators=(",", ":"))
    return "file_" + hashlib.sha256(identity.encode()).hexdigest()[:32]


def _load_cached_channel_attachment(
    attachment_id: str, *, tenant_id: str, user_id: str
) -> ChatAttachmentRead | None:
    """复用本消息已校验的原文件；摘要或归属不符时绝不把缓存交给当前用户。"""
    from app.session.attachment_store import (
        _attachment_directory,
        read_staged_chat_attachment,
        sandbox_attachment_path,
    )
    from app.session.attachments import parse_chat_attachment

    directory = _attachment_directory(
        tenant_id=tenant_id, user_id=user_id, attachment_id=attachment_id
    )
    try:
        if directory.is_symlink() or (directory / "metadata.json").is_symlink():
            return None
        metadata = json.loads((directory / "metadata.json").read_text())
        attachment = ChatAttachmentRead.model_validate({
            "id": attachment_id,
            "filename": metadata["filename"],
            "content_type": metadata["content_type"],
            "size": metadata["size"],
            "sha256": metadata["sha256"],
        })
        data = read_staged_chat_attachment(attachment, tenant_id=tenant_id, user_id=user_id)
        if data is None or len(data) > MAX_CHANNEL_MEDIA_BYTES:
            return None
        parsed = parse_chat_attachment(attachment.filename, attachment.content_type, data)
        return parsed.model_copy(update={
            "id": attachment_id,
            "sha256": attachment.sha256,
            "sandbox_path": sandbox_attachment_path(attachment),
        })
    except (OSError, ValueError, TypeError, KeyError):
        return None


def inbound_attachments_to_chat(
    binding: ChannelBinding,
    inbound: ChannelInbound,
    *,
    db_engine: Any = None,
    tenant_id: str,
    user_id: str,
) -> list[ChatAttachmentRead]:
    """Download channel media and stage it through the web attachment pipeline."""
    from app.channels.adapters.base import get_channel_adapter
    from app.session.attachment_store import stage_chat_attachment
    from app.session.attachments import parse_chat_attachment

    download_media = getattr(get_channel_adapter(inbound.channel), "download_media", None)
    if not callable(download_media):
        logger.warning("渠道 %s 未实现 download_media，跳过附件", inbound.channel)
        return []
    results: list[ChatAttachmentRead] = []
    for index, descriptor in enumerate(inbound.attachments, start=1):
        cache_id = channel_attachment_cache_id(
            tenant_id=tenant_id, user_id=user_id, binding_id=binding.id,
            event_id=inbound.event_id, index=index,
        )
        cached = _load_cached_channel_attachment(cache_id, tenant_id=tenant_id, user_id=user_id)
        if cached is not None:
            results.append(cached)
            continue
        try:
            data = download_media(binding, descriptor, max_bytes=MAX_CHANNEL_MEDIA_BYTES)
            if not data or len(data) > MAX_CHANNEL_MEDIA_BYTES:
                logger.warning(
                    "渠道附件为空或超过大小上限 binding=%s media_id=%s size=%s",
                    binding.id,
                    cache_id,
                    len(data) if data else 0,
                )
                continue
            normalized_image = normalize_image_media(data)
            if descriptor.kind == "image" and normalized_image is None:
                raise ValueError("渠道图片内容不是受支持的图片格式")
            if normalized_image is not None:
                data, descriptor.content_type, extension = normalized_image
                descriptor.kind = "image"
                descriptor.filename = filename_with_extension(
                    descriptor.filename or descriptor.media_id,
                    extension,
                )
            elif descriptor.filename and (
                not descriptor.content_type
                or descriptor.content_type == "application/octet-stream"
            ):
                descriptor.content_type = (
                    mimetypes.guess_type(descriptor.filename)[0]
                    or descriptor.content_type
                )
            parsed = parse_chat_attachment(
                descriptor.filename or descriptor.media_id,
                descriptor.content_type or None,
                data,
            )
            # 首次下载即使用稳定ID暂存，繁忙重试可直接复用，避免重复下载与签名过期。
            parsed = parsed.model_copy(update={"id": cache_id})
            results.append(
                stage_chat_attachment(parsed, data, tenant_id=tenant_id, user_id=user_id)
            )
        except Exception:
            logger.exception(
                "渠道附件处理失败 binding=%s attachment_id=%s", binding.id, cache_id
            )
    return results
