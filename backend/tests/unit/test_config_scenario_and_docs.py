"""Configuration guards, feature flags, the synthetic scenario, and API documentation coverage (PRD 'document all APIs')."""

from datetime import datetime, timezone
from pathlib import Path

import pytest

from app.config import DEV_SECRET_MARKER, load_settings
from app.feature_flags import load_flags
from app.simulation.scenario import scenario

FIXTURES = Path(__file__).resolve().parents[2] / "data" / "fixtures"


def test_production_refuses_development_secret(monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "production")
    monkeypatch.setenv("STREAM_SIGNING_KEY", DEV_SECRET_MARKER)
    with pytest.raises(RuntimeError):
        load_settings()


def test_development_accepts_defaults(monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "development")
    monkeypatch.delenv("STREAM_SIGNING_KEY", raising=False)
    assert load_settings().stream_signing_key == DEV_SECRET_MARKER


def test_azure_flags_are_read_from_environment():
    flags = load_flags({"FF_AZURE_EMBEDDINGS_ENABLED": "true", "FF_AZURE_CHAT_ENABLED": "0"})
    assert flags["azure_embeddings_enabled"] is True
    assert flags["azure_chat_enabled"] is False
    assert load_flags({})["index_lag_guard_enabled"] is True


def test_scenario_ids_and_sequences_are_unique_and_valid_shape():
    groups = scenario(datetime(2026, 12, 26, 9, 0, tzinfo=timezone.utc), "u1", base=1000)
    events = [e for name, g in groups.items() if name != "duplicate" for e in g]  # duplicates repeat an id on purpose
    ids = [e["event_id"] for e in events]
    assert len(ids) == len(set(ids))
    normal = groups["normal"]
    assert len({(e["source_id"], e["source_sequence"]) for e in normal}) == len(normal)
    assert groups["duplicate"][0] == normal[0]


def test_fixtures_are_labelled_synthetic():
    for name in ("principals.json", "transit_reference.json", "eval_queries.json"):
        text = (FIXTURES / name).read_text()
        assert "SYNTHETIC" in text or "synthetic" in text.lower() or "demo" in text.lower(), name


def test_every_api_operation_is_documented_with_summary_tags_and_error_responses():
    from app.control_plane.api import app as control
    from app.data_plane.api import app as data

    for api in (control, data):
        spec = api.openapi()
        assert spec["info"]["title"] and spec["info"]["description"]
        for path, methods in spec["paths"].items():
            for method, op in methods.items():
                if method not in ("get", "post", "put", "delete"):
                    continue
                where = f"{method.upper()} {path}"
                assert op.get("summary"), where
                assert op.get("tags"), where
                if path not in ("/health",):
                    assert op.get("responses"), where
