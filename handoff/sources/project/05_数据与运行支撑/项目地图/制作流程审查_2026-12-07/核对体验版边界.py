"""Probe two reviewed pure functions from the archived demo without running it."""

import ast
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path

SRC = (
    Path(__file__).resolve().parents[2]
    / "框架拆解/2026-12-04_朋友体验版/静态解包/Investment_OS_体验版/首版/paper.py"
)


def run_checks():
    data = SRC.read_bytes()
    tree = ast.parse(data)
    names = {"independent_risk", "reconcile"}
    chosen = [f for f in tree.body if isinstance(f, ast.FunctionDef) and f.name in names]
    assert {f.name for f in chosen} == names
    assert not any(isinstance(n, (ast.Import, ast.ImportFrom)) for f in chosen for n in ast.walk(f))
    env = {
        "__builtins__": {"all": all, "bool": bool, "len": len, "round": round, "str": str,
                         "RuntimeError": RuntimeError},
        "Decimal": Decimal,
        "SYMBOLS": {"TESTA"},
        "instant": datetime.fromisoformat,
    }
    exec(compile(ast.Module(body=chosen, type_ignores=[]), str(SRC), "exec"), env)
    current = datetime(2026, 12, 7, 21, 6, tzinfo=timezone.utc)
    intent = {
        "id": "SIM-TARGET-01", "account_version": 0, "class": "fixture",
        "strategy": "sim", "strategy_version": "1", "expires_at": "2026-12-08T16:00:00Z",
        "hypothesis": "SIM-HYP-1", "research_approval": "SIM-APPROVAL-1",
        "symbol": "TESTA", "expected_notional": 100, "nav": 1000,
        "quantity": 10, "expected_fees": 1,
    }
    account = {"revision": 0, "label": "fixture-test",
               "account_state": {"cash": 1000, "positions": []}}
    approval = {"subject": "sim", "version": "1", "approval_class": "fixture-paper"}
    risk = env["independent_risk"]
    zero = risk(dict(intent, score=0), account, approval, current)
    pos = risk(dict(intent, score=1), account, approval, current)
    missing = risk(dict(intent, score=None), account, approval, current)
    assert zero["checks"]["evidence_chain"] is False and not zero["allow"]
    assert not missing["checks"]["evidence_chain"] and not missing["allow"]
    assert pos["checks"]["evidence_chain"] and pos["allow"]

    def outcome(fill_qty):
        return {
            "history": [{"fills": [{"order_id": intent["id"], "qty": fill_qty,
                                   "price": 10, "fee": 1}]}],
            "account": {"revision": 1, "account_state": {
                "cash": 1000 - 10 * fill_qty - 1,
                "positions": [{"symbol": "TESTA.US", "qty": fill_qty}],
            }},
        }
    rec = env["reconcile"]
    full = rec(intent, account["account_state"], outcome(10))
    assert full["fill"]["qty"] == 10 and full["cash"] == 899
    try:
        rec(intent, account["account_state"], outcome(4))
    except RuntimeError as e:
        partial = str(e)
    else:
        raise AssertionError("Archived demo now handles partial fill; reassess specification")
    assert partial == "paper position does not reconcile"
    return {
        "status": "ARCHIVED_PURE_FUNCTIONS_PROBED",
        "source_sha256": hashlib.sha256(data).hexdigest(),
        "function_lines": {f.name: f.lineno for f in chosen},
        "risk_zero_score": zero["checks"]["evidence_chain"],
        "risk_positive_score": pos["checks"]["evidence_chain"],
        "risk_missing_score": missing["checks"]["evidence_chain"],
        "complete_fill_cash": full["cash"],
        "partial_fill_rejection": partial,
        "limit": "Read only two source functions. Used synthetic inputs. No companion engine, account, or actual order was used."
    }


if __name__ == "__main__":
    print(json.dumps(run_checks(), ensure_ascii=False, indent=2))
