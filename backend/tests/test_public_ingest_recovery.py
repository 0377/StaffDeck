"""恢复原导入子任务，确保当前分支可见、内容校验与取消边界。"""
import base64
from hashlib import sha256

import pytest
from app.db.models import (
    AgentProfile,
    APIJob,
    KnowledgeBase,
    KnowledgeDocument,
    KnowledgeIngestJob,
    Tenant,
    User,
)
from app.knowledge.service import IngestPayload, KnowledgeService
from app.public_api import resources
from app.public_api.jobs import JobCancelled
from fastapi import HTTPException
from sqlmodel import Session, SQLModel, create_engine, select


@pytest.fixture
def db(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'ingest.db'}")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(Tenant(id="t", name="T"))
        actor = User(id="u", tenant_id="t", username="author", role="admin", password_hash="x")
        db.add(actor)
        db.add(AgentProfile(id="a", tenant_id="t", name="IT", metadata_json={"owner_user_id": "u"}))
        db.add(KnowledgeBase(id="kb", tenant_id="t", name="IT manual"))
        db.commit()
        monkeypatch.setattr(resources, "_job_actor", lambda *_: (None, actor))
        # 执行真正的解析与分支复制，仅将线程调度换为同步，隔离模型和生产数据库。
        monkeypatch.setattr(resources, "enqueue_async_job",
                            lambda name, fn, child_id: KnowledgeService(db)._run_ingest_job(child_id))
        yield db
    engine.dispose()


def _pending(db, number):
    content = f"# 操作手册 {number}\n核对流程后提交，失败时保留单据。"
    encoded = base64.b64encode(content.encode()).decode()
    entry = {"external_id": f"manual-{number}", "title": f"手册 {number}", "content": content,
             "source_ref": f"manual/{number}"}
    job = APIJob(id=f"parent-{number}", tenant_id="t", credential_id="internal", agent_id="a",
                 kind="knowledge.ingest", status="running",
                 request_json={"knowledge_base_id": "kb", "entries": [entry]})
    db.add(job)
    db.commit()
    child = KnowledgeService(db).create_ingest_job(IngestPayload(
        tenant_id="t", knowledge_base_id="kb", filename=f"manual-{number}-0.md",
        title=entry["title"], content_base64=encoded,
        metadata={"external_id": entry["external_id"], "source_ref": entry["source_ref"],
                  "_public_api_job_id": job.id, "_public_api_entry_index": 0,
                  "_public_api_content_sha256": sha256(encoded.encode()).hexdigest()},
    ))
    return job, child


def test_resume_reuses_child_and_copies_previous_completed_document(db):
    first, child1 = _pending(db, 1)
    second, child2 = _pending(db, 2)
    # 两个原子任务均排队于旧快照；恢复须逐篇创建当前分支后继版本。
    for parent, child in [(first, child1), (second, child2)]:
        result = resources.execute_knowledge_ingest(db, parent)
        assert result["documents"][0]["job_id"] == child.id
        assert result["documents"][0]["status"] == "succeeded"
    db.refresh(child2)
    visible = db.exec(select(KnowledgeDocument).where(
        KnowledgeDocument.knowledge_base_version_id == child2.knowledge_base_version_id,
    )).all()
    assert {doc.metadata_json["external_id"] for doc in visible} == {"manual-1", "manual-2"}
    assert len(db.exec(select(KnowledgeIngestJob)).all()) == 2
    # 成功子任务已清除内嵌原文，仍应通过指纹复用，不能再次入库。
    assert resources.execute_knowledge_ingest(db, second)["documents"][0]["job_id"] == child2.id
    assert len(db.exec(select(KnowledgeDocument)).all()) == 3


def test_resume_refuses_changed_source_content(db):
    job, child = _pending(db, 1)
    body = dict(job.request_json)
    body["entries"] = [{**body["entries"][0], "content": "changed content"}]
    job.request_json = body
    db.add(job)
    db.commit()
    with pytest.raises(RuntimeError, match="content mismatch"):
        resources.execute_knowledge_ingest(db, job)
    db.refresh(child)
    assert child.status == "queued" and child.document_id is None


def test_cancelled_parent_never_resumes_child(db):
    job, child = _pending(db, 1)
    job.cancel_requested = True
    db.add(job)
    db.commit()
    with pytest.raises(JobCancelled):
        resources.execute_knowledge_ingest(db, job)
    db.refresh(child)
    assert child.status == "queued"


def test_resume_rechecks_current_manager_permission(db, monkeypatch):
    job, child = _pending(db, 1)
    viewer = User(id="viewer", tenant_id="t", username="viewer", role="member", password_hash="x")
    db.add(viewer)
    db.commit()
    monkeypatch.setattr(resources, "_job_actor", lambda *_: (None, viewer))
    with pytest.raises(HTTPException) as error:
        resources.execute_knowledge_ingest(db, job)
    assert error.value.status_code == 403
    db.refresh(child)
    assert child.status == "queued" and child.document_id is None
