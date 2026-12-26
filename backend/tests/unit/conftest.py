import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).resolve().parents[2] / "data" / "fixtures"


@pytest.fixture
def principals():
    """Principal table as the gate sees it (kind, status, allowed types). Secrets are not needed here."""
    rows = json.loads((FIXTURES / "principals.json").read_text())["principals"]
    table = {}
    for r in rows:
        table[r["principal_id"]] = {"principal_id": r["principal_id"], "kind": r["kind"], "status": "active",
                                    "allowed_event_types": r["allowed_event_types"]}
    return table
