"""Explicit document collections keep their identities; legacy collections still migrate."""
import pytest
from sqlalchemy import inspect
from sqlmodel import Session, SQLModel, create_engine, select

from app.db.database import _split_document_backed_knowledge_bases
from app.db.models import KnowledgeBase, KnowledgeBaseVersion, KnowledgeDocument


@pytest.mark.parametrize("preserve", [True, False])
def test_collection_migration_respects_explicit_preservation(preserve):
    engine = create_engine("sqlite://")
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        db.add(KnowledgeBase(
            id="collection", tenant_id="tenant", name="Collection",
            metadata_json={"preserve_document_collection": preserve},
        ))
        db.add(KnowledgeBaseVersion(
            id="version", tenant_id="tenant", knowledge_base_id="collection", name="Collection",
        ))
        for index in range(2):
            db.add(KnowledgeDocument(
                id=f"document-{index}", tenant_id="tenant", knowledge_base_id="collection",
                knowledge_base_version_id="version", filename=f"document-{index}.txt",
                file_type="txt", status="ready",
            ))
        db.commit()

    tables = set(inspect(engine).get_table_names())
    for _ in range(2):
        with engine.begin() as connection:
            _split_document_backed_knowledge_bases(connection, tables)

    with Session(engine) as db:
        documents = db.exec(select(KnowledgeDocument)).all()
        if preserve:
            assert len(db.exec(select(KnowledgeBase)).all()) == 1
            assert {row.knowledge_base_id for row in documents} == {"collection"}
            assert {row.knowledge_base_version_id for row in documents} == {"version"}
        else:
            assert len({row.knowledge_base_id for row in documents}) == 2
            assert all(row.knowledge_base_id != "collection" for row in documents)
