"""Model worker configuration must not retain an ORM session or shared mutable values."""
from app.db.models import ModelConfig
from sqlalchemy import inspect
from sqlalchemy.pool import StaticPool
from sqlmodel import Session, SQLModel, create_engine
from staffdeck_harness.bridge.model_snapshot import model_config_snapshot


def test_snapshot_survives_original_session_closure_and_isolates_nested_options():
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    SQLModel.metadata.create_all(engine)
    with Session(engine) as db:
        row = ModelConfig(
            id="model", tenant_id="tenant", name="test", model="test-model",
            api_key_encrypted="opaque-value", extra_body_json={"nested": {"value": "original"}},
        )
        db.add(row)
        db.commit()
        snapshot = model_config_snapshot(row)
        snapshot.extra_body_json["nested"]["value"] = "changed"
        assert row.extra_body_json["nested"]["value"] == "original"

    assert inspect(snapshot).session is None
    assert snapshot.model == "test-model"
    assert snapshot.api_key_encrypted == "opaque-value"
    assert snapshot.extra_body_json["nested"]["value"] == "changed"
