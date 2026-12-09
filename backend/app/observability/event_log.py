from __future__ import annotations

import logging
import sqlite3
from time import monotonic, sleep
from collections.abc import Callable
from typing import Any

from sqlmodel import Session
from sqlalchemy.exc import OperationalError

from app.db.models import AgentEvent

logger = logging.getLogger(__name__)


class EventLog:
    def __init__(
        self,
        db: Session,
        *,
        event_sink: Callable[[str, dict[str, Any]], None] | None = None,
    ):
        self.db = db
        self._event_sink = event_sink
        self._turn_id: str | None = None
        self._client_turn_id: str | None = None
        # Set by the engine that actually runs the turn ("harness_v3" when the Harness v3 bridge is active).
        # Legacy call sites stamp "harness_v2" literally; the override keeps every event of a turn consistent.
        self.execution_engine: str | None = None

    def bind_turn(self, turn_id: str, client_turn_id: str | None = None) -> None:
        self._turn_id = str(turn_id or "").strip() or None
        self._client_turn_id = str(client_turn_id or "").strip() or None

    def record(self, tenant_id: str, session_id: str, event_type: str, payload: dict[str, Any]) -> AgentEvent:
        traced_payload = dict(payload)
        if self._turn_id:
            traced_payload.setdefault("turn_id", self._turn_id)
            traced_payload.setdefault("user_message_id", self._turn_id)
        if self._client_turn_id:
            traced_payload.setdefault("client_turn_id", self._client_turn_id)
        if self.execution_engine and traced_payload.get("execution_engine") in (None, "harness_v2"):
            traced_payload["execution_engine"] = self.execution_engine
        event = AgentEvent(
            tenant_id=tenant_id,
            session_id=session_id,
            event_type=event_type,
            payload_json=traced_payload,
        )
        self.db.add(event)
        if self._event_sink is not None:
            try:
                self._event_sink(event_type, traced_payload)
            except Exception:
                logger.exception("event_sink 调用失败 event_type=%s", event_type)
        return event

    def record_checkpoint(
        self,
        tenant_id: str,
        session_id: str,
        event_type: str,
        payload: dict[str, Any],
        *,
        identity: Any = None,
        services: Any = None,
    ) -> AgentEvent | None:
        """持久化执行进度；不得让日志写入影响主执行事务。"""
        from staffdeck_harness.runtime.services import runtime_services
        # 每条进度使用新事务，避免 SQLite 旧读快照升级写事务失败后污染主会话。
        # 同时保留事件推送和轮次身份，主执行状态仍由原事务负责提交。
        services = services if services is not None else runtime_services(self.db)
        deadline = monotonic() + 2.0
        delay = 0.025
        while True:
            try:
                with services.session(identity, purpose="trace") as trace_db:
                    # 成功提交后才推送，锁重试不会产生重复进度通知。
                    log = EventLog(trace_db)
                    log.bind_turn(self._turn_id, self._client_turn_id)
                    log.execution_engine = self.execution_engine
                    event = log.record(tenant_id, session_id, event_type, payload)
                    trace_db.commit()
                    trace_db.refresh(event)
                    trace_db.expunge(event)
                if self._event_sink is not None:
                    try:
                        self._event_sink(event_type, event.payload_json)
                    except Exception:
                        logger.exception("event_sink 调用失败 event_type=%s", event_type)
                return event
            except OperationalError as exc:
                # 仅重试 SQLite 的短暂锁冲突，且每次都已关闭失败事务。
                # 不吞掉其他数据库错误，也不重放业务操作。
                code = getattr(exc.orig, "sqlite_errorcode", 0)
                if (not isinstance(exc.orig, sqlite3.Error)
                        or (code & 0xFF) not in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}):
                    raise
                if monotonic() >= deadline:
                    # 进度是独立的观测记录。锁超过重试窗口时保留服务端诊断，继续主任务。
                    logger.warning("跳过被 SQLite 锁阻塞的进度写入 event_type=%s sqlite_code=%s",
                                   event_type, code)
                    return None
                sleep(delay)
                delay = min(delay * 2, 0.2)
