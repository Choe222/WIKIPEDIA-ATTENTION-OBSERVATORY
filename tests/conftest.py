from __future__ import annotations

from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


import pytest


@pytest.fixture(autouse=True)
def isolate_budget_ledger(tmp_path, monkeypatch):
    # Fake remote jobs must never contaminate the operator's persistent budget.
    monkeypatch.setenv("BUDGET_LEDGER_PATH", str(tmp_path / "test-budget-ledger.json"))
