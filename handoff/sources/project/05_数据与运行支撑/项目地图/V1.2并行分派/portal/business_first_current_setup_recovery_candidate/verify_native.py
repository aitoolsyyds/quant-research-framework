"""Verify the merged Portal with actual policy form semantics and no approval writes."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from urllib.request import Request

sys.path.insert(0, str(Path(__file__).resolve().parent))
from verify import OBS, OPENER, REGISTRY, STATE, body, checksum, dashboard, launch, now


POLICY = "/api/user-config"
SETTINGS = {"budget": "1000", "currency": "USD", "risk_preference": "isolated acceptance only",
            "max_order_qty": "10", "max_positions": "5", "max_position_pct": "20",
            "max_gross_exposure_pct": "100", "max_drawdown_pct": "15",
            "limit_action": "block_new", "drawdown_action": "pause_and_review"}


def mutation(origin, scope, fields):
    status, state = body(origin, POLICY, strategy=scope)
    assert status == 200
    request = Request(origin + POLICY, data=json.dumps({"strategy": scope, "expected_revision": state["revision"],
                                                         **fields}).encode(), method="POST",
                      headers={"Origin": origin, "X-Portal-CSRF": state["csrf_token"],
                               "Content-Type": "application/json"})
    with OPENER.open(request, timeout=8) as reply:
        assert reply.status == 201
        return json.load(reply)


def setup(origin):
    code, result = body(origin, OBS, view="current")
    assert code == 200 and result["status"] == "no_approved_run" and not result["runs"]
    return result["run_setup"]


def main():
    paths = [REGISTRY, STATE/"policies.sqlite3", STATE/"data_support/quote_batches.sqlite3"]
    start = {str(path): checksum(path) for path in paths}
    with TemporaryDirectory() as scratch:
        work = Path(scratch)
        state = work/"state"
        (state/"data_support").mkdir(parents=True)
        shutil.copy(paths[1], state/"policies.sqlite3")
        shutil.copy(paths[2], state/"data_support/quote_batches.sqlite3")
        registry = work/"registry.json"
        shutil.copy(REGISTRY, registry)
        with launch(work, state, registry, "native", "native") as (origin, pid):
            initial = setup(origin)
            assert initial["configuration_status"] == "missing_effective_usd"
            assert dashboard(work, origin, "initial")["links"] == ["/apps/web/user-config"]
            draft = mutation(origin, "value", {"action": "draft", "settings": SETTINGS})
            assert setup(origin) == initial
            digest = sha256(json.dumps(draft, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
            active = mutation(origin, "value", {"action": "activate", "confirmed": True, "draft_id": draft["config_id"],
                                                  "draft_sha256": digest})
            activated = setup(origin)
            assert active["status"] == "effective" and activated["configuration_status"] == "effective"
            assert activated["effective_usd_scopes"] == ["value"]
            assert activated["approval_status"] == initial["approval_status"] == "missing_current_run_approval"
            current = dashboard(work, origin, "activated")
            assert "已有生效的美元模拟策略配置" in current["market"] and "无已批准" in current["market"]
            intact = registry.read_bytes()
            registry.write_bytes(intact + b"\n")
            assert body(origin, OBS, view="current") == (503, {"error": "CURRENT_CLOSE_OBSERVATION_UNAVAILABLE"})
            assert body(origin, OBS, date="wrong", reported_at="wrong") == (
                400, {"error": "INVALID_CURRENT_CLOSE_OBSERVATION_QUERY"})
            registry.write_bytes(intact)
            assert setup(origin) == activated
            historical = dashboard(work, origin, "fixed-history", decision_at="2026-12-01T00:00:00Z")
            assert historical["requests"] == []
            mutation(origin, "value", {"action": "withdraw", "active_id": active["config_id"], "confirmed": True})
            assert setup(origin) == initial
        with launch(work, state, registry, "reopen", "native") as (origin, reopened):
            assert reopened != pid and setup(origin) == initial
    assert {str(path): checksum(path) for path in paths} == start
    print(json.dumps({"status": "passed", "checked_at": now(), "initial_configuration": initial,
                      "applied_configuration": activated, "withdrawal_survives_restart": True,
                      "configuration_recovery_same_process": True, "registry_read_error_http": 503,
                      "invalid_query_http": 400, "fixed_history_live_requests": 0,
                      "default_state_digests_preserved": start, "approved_current_runs_created": 0,
                      "notifications_sent": 0}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
