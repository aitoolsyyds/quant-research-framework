"""Independent risk rules, execution receipt reconciliation and fixture replay."""
import json
import math
import subprocess
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from common import digest, canonical, instant, read, save, now, worker
from quant import BENCHMARK, SYMBOLS, frames, xcals
from store import connect

FIXTURE_STRATEGY = "fixture-combined-v1"


def paper_call(root, dest, action, payload, tag):
    dest.mkdir(parents=True, exist_ok=True)
    infile, output = dest / f"{tag}-request.json", dest / f"{tag}-response.json"
    save(infile, payload)
    worker("vibe", "vibe_worker.py", ["paper", action, "--input", infile, "--output", output,
                                      "--ledger", root / "paper.sqlite"], dest / f"{tag}.log")
    return read(output)


def independent_risk(intent, account, approval, clock):
    checks = {
        "account_version": account["revision"] == intent["account_version"],
        "isolated": intent["class"] == "fixture" and account["label"].startswith("fixture-"),
        "approved_strategy": bool(approval) and approval["subject"] == intent["strategy"] and
                             approval["version"] == intent["strategy_version"] and
                             approval["approval_class"] == "fixture-paper",
        "expires_at": clock < instant(intent["expires_at"]),
        "evidence_chain": bool(intent["hypothesis"] and intent["score"] and intent["research_approval"]),
        "universe": intent["symbol"] in SYMBOLS,
        "size_and_cash": (0 < intent["expected_notional"] <= intent["nav"] * .51 and
                          0 < intent["quantity"] and
                          intent["expected_notional"] + intent["expected_fees"] <= account["account_state"]["cash"]),
    }
    return {"version": "independent-risk-v1", "allow": all(checks.values()), "checks": checks}


def reconcile(intent, initial, outcome):
    history = outcome["history"]
    account = outcome["account"]
    fills = [fill for step in history for fill in step.get("fills", []) if fill.get("order_id") == intent["id"]]
    if not fills:
        if account["revision"] != intent["account_version"]:
            raise RuntimeError("paper account advanced without the expected order id")
        return None
    if len(fills) != 1 or account["revision"] != intent["account_version"] + 1:
        raise RuntimeError("paper receipt reconciliation failed")
    fill = fills[0]
    qty = Decimal(str(fill["qty"]))
    bill = qty * Decimal(str(fill["price"])) + Decimal(str(fill["fee"]))
    expected = round(Decimal(str(initial["cash"])) - bill, 2)
    if Decimal(str(account["account_state"]["cash"])) != expected:
        raise RuntimeError("paper cash does not reconcile")
    positions = {p["symbol"]: Decimal(str(p["qty"])) for p in account["account_state"]["positions"]}
    earlier = {p["symbol"]: Decimal(str(p["qty"])) for p in initial["positions"]}
    earlier[intent["symbol"] + ".US"] = earlier.get(intent["symbol"] + ".US", Decimal(0)) + qty
    if positions != earlier or qty != intent["quantity"]:
        raise RuntimeError("paper position does not reconcile")
    return {"cash": account["account_state"]["cash"], "positions": account["account_state"]["positions"],
            "fees": fill["fee"], "account_version": account["revision"], "fill": fill,
            "history_size": len(history)}


def execute_fixture(root, dest, intent, approval, payload, *, lose=False, abandon=False):
    # A single writer coordinates durable intentions and the Vibe CAS ledger.
    # On process death after Vibe commit this transaction rolls back to "submitting".
    order_id = intent["id"]
    with connect(root, write=True) as db:
        db.execute("INSERT OR IGNORE INTO paper_intents VALUES (?,?,?,?,?,NULL,NULL,?)",
                   (order_id, intent["account_id"], intent["account_version"], "submitting", canonical(intent), now().isoformat()))
    with connect(root, write=True) as db:
        old = db.execute("SELECT * FROM paper_intents WHERE id=?", (order_id,)).fetchone()
        if old["intent"] != canonical(intent):
            raise ValueError("order id reused with different instruction")
        if old["outcome"]:
            return json.loads(old["outcome"])
        def inspect(tag):
            return paper_call(root, dest, "status", payload, f"{order_id}-{tag}")
        def finish(status, **data):
            out = {"status": status, "order_id": order_id, **data}
            db.execute("UPDATE paper_intents SET status=?,outcome=?,updated_at=? WHERE id=?",
                       (status, canonical(out), now().isoformat(), order_id))
            return out
        before = inspect("before")
        existing = reconcile(intent, intent["account_state_before"], before)
        if existing:
            return finish("reconciled", receipt=existing, recovered=True, risk=intent["risk"])
        risk = independent_risk(intent, before["account"], approval, instant(payload["clock"]))
        if not risk["checks"]["expires_at"]:
            return finish("expired", risk=risk)
        if abandon:
            return finish("abandoned", risk=risk, reason="operator selected no trade in scenario")
        if not risk["allow"]:
            return finish("rejected", risk=risk)
        try:
            settlement = paper_call(root, dest, "settle", {
                **payload, "date": intent["session"], "account_version": intent["account_version"],
                "order_id": order_id,
                "orders": [{"symbol": intent["symbol"] + ".US", "side": "buy", "qty": intent["quantity"]}],
                "required_symbols": [intent["symbol"]],
            }, f"{order_id}-submit")
        except subprocess.TimeoutExpired:
            after_timeout = inspect("after-timeout")
            receipt = reconcile(intent, intent["account_state_before"], after_timeout)
            if receipt:
                return finish("reconciled", receipt=receipt, recovered=True, risk=risk)
            return finish("unsubmitted_after_timeout", risk=risk, reason="checked account and history; no automatic resubmission")
        if not settlement["committed"]:
            return finish("rejected_by_matcher", risk=risk, response=settlement["result"])
        if lose:
            raise TimeoutError("injected lost response after Vibe committed")
        after = inspect("after")
        receipt = reconcile(intent, intent["account_state_before"], after)
        if receipt is None:
            raise RuntimeError("Vibe settlement committed without expected fill")
        return finish("filled", risk=risk, receipt=receipt)


def demo(root, dest, validation, bars, scenarios=("normal", "risk_reject", "abandon", "lost_response", "expired"),
         dedup_key=None):
    """Historical fault injection with a separate simulated account per scenario."""
    import uuid
    plan = read(validation)
    record = next(r for r in plan["runs"].values() if r["arm"] == "combined" and r["slippage_bps_per_side"] == 5)
    decisions = read(Path(validation).parent / Path(record["artifacts"]).parent / "decisions.json")
    choice = next(d for d in decisions if d["selected"])
    symbol, decision = choice["selected"], instant(choice["execution_at"])
    day = decision.date().isoformat()
    cal = xcals.get_calendar("XNYS")
    close = cal.session_close(day).to_pydatetime()
    prior_day = cal.previous_session(day)
    data = frames(bars)
    price = float(data[symbol].loc[prior_day, "close"])
    bar_hash = digest(Path(bars).read_bytes())
    reviewer = "automated-fixture-owner"
    with connect(root, write=True) as db:
        db.execute("INSERT OR IGNORE INTO approvals VALUES (?,?,?,?,?,?,?)",
                   (FIXTURE_STRATEGY, "combined", FIXTURE_STRATEGY, "fixture-paper", reviewer,
                    now().isoformat(), canonical({"accepted_validation": plan["run_id"], "scope": "synthetic replay only"})))
        approval = dict(db.execute("SELECT * FROM approvals WHERE id=?", (FIXTURE_STRATEGY,)).fetchone())
    out = {}
    for name in scenarios:
        label = f"fixture-{dest.name}-{name}"
        base = {"bars": str(bars), "bars_hash": bar_hash, "clock": (close + timedelta(minutes=35)).isoformat(), "label": label}
        suffix = digest(canonical([dedup_key, name]).encode())[:32] if dedup_key else uuid.uuid4().hex
        intent_id = "ios-" + suffix
        with connect(root) as db:
            existing = db.execute("SELECT intent FROM paper_intents WHERE id=?", (intent_id,)).fetchone()
        if existing:
            intent = json.loads(existing["intent"])
        else:
            created = paper_call(root, dest, "create", {**base, "clock": decision.isoformat()}, f"{name}-create")
            quantity = math.floor(5000 / price) * (30 if name == "risk_reject" else 1)
            expiry = close + timedelta(minutes=25 if name == "expired" else 60)
            intent = {
                "id": intent_id, "class": "fixture", "strategy": "combined", "strategy_version": FIXTURE_STRATEGY,
                "account_id": created["id"], "account_version": 0, "account_state_before": created["account_state"],
                "symbol": symbol, "session": day, "expires_at": expiry.isoformat(), "quantity": quantity,
                "target_weight": .05, "nav": 100000, "expected_notional": quantity * price, "expected_fees": max(1, quantity * .01),
                "prior_close": price, "hypothesis": choice["hypotheses"][symbol], "research_approval": True,
                "score": choice["scores"][symbol], "audit_run": plan["run_id"],
            }
            intent["risk"] = independent_risk(intent, created, approval, instant(base["clock"]))
        payload = {**base, "account_id": intent["account_id"]}
        try:
            result = execute_fixture(root, dest, intent, approval, payload, lose=name == "lost_response", abandon=name == "abandon")
        except TimeoutError:
            if name != "lost_response":
                raise
            result = execute_fixture(root, dest, intent, approval, payload)
        account = paper_call(root, dest, "status", payload, f"{name}-verified")
        expected = {"normal": "filled", "risk_reject": "rejected", "abandon": "abandoned",
                    "lost_response": "reconciled", "expired": "expired"}[name]
        expected_version = int(name in ("normal", "lost_response"))
        correct_status = result["status"] == expected or (dedup_key and name == "normal" and result["status"] == "reconciled")
        if not correct_status or account["account"]["revision"] != expected_version or len(account["history"]) != expected_version:
            raise AssertionError(f"paper fixture {name}: {result}")
        out[name] = {"outcome": result, "account_version": account["account"]["revision"],
                     "cash": account["account"]["account_state"]["cash"],
                     "positions": account["account"]["account_state"]["positions"], "history_size": len(account["history"])}
    save(dest / "paper-demo.json", out)
    return out
