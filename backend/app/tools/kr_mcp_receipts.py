"""只重试已知 KR 调用的本地账本保存，保留外部调用次数及已生成的 hcall。"""
import sqlite3
import time

from sqlalchemy import inspect, update
from sqlalchemy.exc import OperationalError


def save_receipt(db, row, values, expected_status, *, retry=False):
    """SQLite 写锁时以相同账本身份和终态重试，状态变化时保留另一事务的结果。"""
    if (not retry or db.get_bind().dialect.name != "sqlite" or db.new or db.dirty or db.deleted):
        for name, value in values.items():
            setattr(row, name, value)
        db.add(row)
        db.commit()
        return

    model = type(row)
    row_id, = inspect(row).identity
    statement = (update(model).where(model.id == row_id, model.status == expected_status)
                 .values(**values).execution_options(synchronize_session=False))
    # 保存范围只有当前账本行；重试既不重新执行工具，也不变更既有请求身份。
    delays = (0.05, 0.1, 0.2, None)
    for delay in delays:
        try:
            if db.execute(statement).rowcount != 1:
                db.rollback()
                raise RuntimeError("当前调用账本已变化，无法保存原回执")
            db.commit()
            db.expire(row)
            return
        except OperationalError as error:
            db.rollback()
            code = getattr(error.orig, "sqlite_errorcode", None)
            if delay is None or code is None or (code & 0xff) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            time.sleep(delay)
