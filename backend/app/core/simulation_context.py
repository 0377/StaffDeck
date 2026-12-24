"""明确的文字试算只携带本题用户事实，保留完整会话供点名回查。"""
from __future__ import annotations

import re

from app.session.session_schema import TurnPlan

# 只处理明确切题或无编号的紧邻追问，不猜测跨场景、指定历史题和真实办理意图。
_NEW = re.compile(r"^(?:换个|切换|独立|单独|新|纯|另一个)?模拟|^新场景.{0,24}模拟")
_CONTINUE = re.compile(r"^(?:又收到|其中|更正[：:]|如果|假如|那[么再]|其余不变|其他不变)")
_REFERENCE = re.compile(r"[A-Za-z]\d+|各场景|上一题|上一个|之前|汇总|分列|对比|只按|回到|切回")
_ACTION = re.compile(r"确认提交|确认办理|实际操作|帮我提交|查一下系统")


def simulation_facts(message: str, context: dict) -> list[str]:
    """上下文已含当前用户消息。越过其他用户话题会丢失指代依据，故只看相邻题。"""
    text = message.strip()
    if _ACTION.search(text) or len(text) > 1000:
        return []
    if _NEW.search(text) and not re.search(r"沿用|继续|汇总|分列|上一题|切回", text):
        return [text]
    if not _CONTINUE.search(text) or _REFERENCE.search(text):
        return []
    users = [
        str(row.get("content") or "").strip()
        for row in context.get("messages", [])
        if isinstance(row, dict) and row.get("role") == "user"
    ]
    if len(users) < 2 or users[-1] != text:
        return []
    base = users[-2]
    if not _NEW.search(base) or _ACTION.search(base) or len(base) > 1000:
        return []
    return [base, text]


def ground_answer(plan: TurnPlan, facts: list[str]) -> str | None:
    """只约束单项纯回答。卡片与执行要求同源，不能把模型推算数或未说明的同额条件当事实。"""
    if not facts or plan.decision != "answer_only" or len(plan.task_frames) != 1:
        return
    frame = plan.task_frames[0]
    if frame.kind != "conversation" or frame.decision != "answer_only" or frame.target_skill_id:
        return
    # 卡片仅引用原话里的短场景标识，避免把模型推测的金额、数量提前当作结论。
    label = re.match(r"^(?:(?:换个|切换|独立|单独|新|纯|另一个)?模拟|新场景)"
                     r"([A-Za-z]\d{1,5}|[\u4e00-\u9fff]{2,6})(?=[：:，,。\s])", facts[0])
    subject = f"模拟场景「{label[1]}」" if label else "本轮模拟题"
    intent = f"核算{subject}" if len(facts) == 1 else f"按补充条件复核{subject}"
    plan.user_intent = frame.user_intent = intent
    frame.requirements = facts.copy()
    frame.slot_hints = {}
    return frame.task_id
