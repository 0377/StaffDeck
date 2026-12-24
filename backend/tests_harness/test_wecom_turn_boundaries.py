"""企微私聊跨题试算、未调用工具的故障、未知操作结果，均不访问真实模型。"""
import pytest
from sqlmodel import Session, SQLModel, create_engine

from app.core.business_reply import UNCONFIRMED_REPLY
from app.db.models import ChatSession, HarnessInvocationRecord, HarnessRunRecord
from app.session.session_schema import PlannedTaskFrame, TurnPlan


@pytest.mark.parametrize(("base", "question", "old"), [
    ("换个模拟F2，不操作。两张各300元，票号不同，独立行程。", "又收到第一张的同一份PDF，合计多少？", "296.66"),
    ("新模拟F4，不查系统。各420元两张发票。", "又收到第一张的同一份PDF，合计多少？", "300元"),
    ("新场景A4，只模拟不操作。键盘库存35，锁定9，申请30。", "其中4个锁定已解除，其他不变。", "鼠标16"),
    ("独立模拟梅林，不操作。两张各265元。", "又收到第一张的同一份PDF。", "松林185"),
    ("", "单独模拟柏林：两张不同票号发票，未说明面额。不查系统。", "同额"),
])
def test_current_simulation_alone_grounds_plan_and_card(base, question, old):
    from app.core.simulation_context import simulation_facts, ground_answer

    def user(text):
        return {"role": "user", "content": text}

    history = [user("模拟A1，不操作。" + old), user(question)]
    if base:
        history += [user(base), {"role": "assistant", "content": "已核算"}, user(question)]
    facts = simulation_facts(question, {"messages": history})
    assert facts == ([base, question] if base else [question])
    plan = TurnPlan(user_intent=old, task_frames=[PlannedTaskFrame(user_intent=old, requirements=[old])])
    ground_answer(plan, facts)
    assert old not in plan.model_dump_json()
    assert plan.task_frames[0].requirements == facts
    assert plan.user_intent == plan.task_frames[0].user_intent
    if "梅林" in base:
        assert "梅林" in plan.user_intent


@pytest.mark.parametrize("question", ["按D2重算", "按各场景分列松林和梅林", "确认提交", "其中A1其余不变"])
def test_explicit_references_and_actions_keep_normal_context(question):
    from app.core.simulation_context import simulation_facts

    messages = [{"role": "user", "content": text}
                for text in ["新模拟D4，不操作。两张各265元", question]]
    assert not simulation_facts(question, {"messages": messages})


def test_failure_guidance_checks_this_turn_and_never_echoes_diagnostics():
    from app.core.response_generator import turn_failure_reply

    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    session = ChatSession(id="s", tenant_id="org", channel="wecom")
    with Session(engine) as db:
        db.add(HarnessRunRecord(id="r", tenant_id="org", session_id="s", task_id="t",
                                task_frame_record_id="f", source_turn_id="prior"))
        db.add(HarnessInvocationRecord(tenant_id="org", session_id="s", task_id="t",
                                      run_id="r", call_id="c", tool_name="submit", request_digest="a"))
        db.commit()
        detail = "HTTP 402 provider_code=401008 secret diagnostics"
        for code in ("PROVIDER_ERROR", "LLM_ERROR"):
            text = turn_failure_reply(db, session, "current", code, detail)
            assert "额度" in text and "secret" not in text and "核对" not in text
            assert turn_failure_reply(db, session, "prior", code, detail) == UNCONFIRMED_REPLY
        text = turn_failure_reply(db, session, "current", "RUNTIME_STORAGE_BUSY", "SQL private")
        assert "存储繁忙" in text and "核对" not in text and "private" not in text
        assert "追踪" in text
        assert turn_failure_reply(db, session, "prior", "RUNTIME_STORAGE_BUSY", "") == UNCONFIRMED_REPLY
