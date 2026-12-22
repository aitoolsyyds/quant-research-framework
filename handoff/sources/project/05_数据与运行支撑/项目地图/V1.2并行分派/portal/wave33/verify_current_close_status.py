"""Read the original Portal routes with canonical authority and an isolated approved-run copy."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import shutil
import subprocess
import sys
from tempfile import mkdtemp

from moderator_verify_canonical_close_once import BATCH_CLOCK, ENGINE, HTTP, ONCE, SOURCE, Verify, digest, read, write

WAVE = Path(__file__).resolve().parent
sys.path[:0] = [str(WAVE.parents[1] / "execution/wave22"), str(ENGINE)]
from verify_managed_writer import SEED, SETTINGS
from domains.user_config import replay

ASSET = "SHARADAR:198508"
DAY = "2026-12-07"


def probe(checks, name, base, path):
    with HTTP.open(base + path, timeout=15) as response:
        raw, status = response.read(), response.status
    saved = checks.output / (name + (".json" if path.startswith("/api/") else ".html"))
    saved.write_bytes(raw)
    checks.record({"name": name, "url": base + path, "http": status, "sha256": digest(saved)})
    return json.loads(raw) if path.startswith("/api/") else raw.decode()


def main():
    target = Path(mkdtemp(prefix="moderator_current_status_", dir=WAVE))
    checks = Verify(target)
    approved_path = ENGINE / "domains/user_config/managed_close_registry.json"
    quotes = ENGINE / "local/data_support/quote_batches.sqlite3"
    protected = {str(path): digest(path) for path in (approved_path, quotes, ENGINE / "local/policies.sqlite3")}
    state = target / "private"
    (state / "data_support").mkdir(parents=True)
    with checks.serve("canonical_empty_registry", state) as base:
        current = probe(checks, "canonical_current_no_approved_run", base, "/api/research-close-observation?view=current")
        assert current["status"] == "no_approved_run" and not current["runs"]
        html = probe(checks, "portfolio_close_panel", base, "/apps/web/research-history")
        assert 'id="current-managed-close"' in html and 'id="current-close-observation"' in html
        historical = probe(checks, "archived_observation", base, "/api/research-close-observation?date=" + DAY
                           + "&reported_at=2026-12-08T11%3A30%3A00Z")
        assert historical["date"] == DAY and historical["quotes"]["session_row_count"] == 2

    seeds = (SEED.replace("2021-11-22", "2026-12-04").replace("2021-11-23", "2026-12-04")
             .replace("2021-11-24", DAY).replace("SHARADAR:999990001", ASSET)
             .replace("isolated_managed_close_control", "managed_current_close"))
    seeded = subprocess.run([sys.executable, "-B", "-c", seeds, str(state / "policies.sqlite3"), json.dumps(SETTINGS)],
                            capture_output=True, text=True, check=True, cwd=ENGINE, timeout=25)
    native = json.loads(seeded.stdout)
    run, config, policy, events = (native[key] for key in ("run_id", "config", "policy", "events"))
    strategy = config["strategy_id"]
    assert strategy != "value"
    shutil.copyfile(quotes, state / "data_support/quote_batches.sqlite3")
    registry_path = target / "test_registry.json"
    registry = read(approved_path)
    baseline = {"session_date": "2026-12-04", "event_upper_seq": 2, "ledger_snapshot_id": events[2]["ledger_id"]}
    registry["runs"][run] = {"source_scope": "managed_current_close", "policy_scope": "value",
                            "opening_baseline": baseline, "config_sha256": replay.document(config)[1],
                            "policy_id": policy["config_id"], "policy_sha256": config["portal_policy"]["sha256"],
                            "native_snapshot_ids": {str(e["event_upper_seq"]): e["ledger_id"] for e in events}}
    write(registry_path, registry)
    route = ["--registry", registry_path]
    action = [*route, ONCE, "--state-dir", state, "--source", SOURCE, "--run-id", run,
              "--session", DAY, "--quote-as-of"]
    query = dict(strategy=strategy, date=DAY, run=run)
    with checks.serve("same_run_unpublished", state, route) as base:
        before = checks.http("market_not_closed", base, **query, reported="2026-12-07T20:59:59Z")
        assert before["reason"] == "awaiting_market_close"
        pending = checks.http("native_close_missing", base, **query, reported="2026-12-07T21:00:00Z")
        assert pending["reason"] == "managed_native_close_not_visible"
        running = probe(checks, "current_waiting_on_native", base, "/api/research-close-observation?view=current")
        assert running["runs"] == [{"run_id": run, "strategy": strategy, "status": pending["reason"]}]
        early = checks.cli("close_with_unregistered_price", [*action, "2026-12-07T21:00:00Z"], code=3)
        assert early["status"] == "awaiting_05_quote_receipt"
        awaiting = probe(checks, "current_waiting_on_report", base, "/api/research-close-observation?view=current")
        assert awaiting["runs"][0]["status"] == "managed_daily_report_not_visible"
        actual = checks.cli("publish_using_real_marks_in_private_state", [*action, BATCH_CLOCK])
        assert actual["status"] == "completed"
        published = actual["daily_report"]["registered_at"]
        at = datetime.fromisoformat(published)
        early_report = checks.http("report_unseen_before_publication", base, **query,
                                   reported=(at - timedelta(microseconds=1)).isoformat())
        assert early_report["reason"] == "managed_daily_report_not_visible"
        ready = probe(checks, "current_report_ready", base, "/api/research-close-observation?view=current")
        assert ready["runs"][0]["status"] == "ready"
    with checks.serve("same_run_reopened", state, route) as base:
        day = checks.http("day_same_native_receipt", base, **query, reported=published)
        week = checks.http("week_same_managed_run", base, **query, period="week", reported=published)
        assert day["ledger_snapshot_id"] == actual["native_close"]["ledger_snapshot_id"]
        assert week["managed_week"]["source_run_id"] == run
        assert week["missing_sessions"] == [f"2026-12-{n:02}" for n in range(8, 12)]
    assert {name: digest(Path(name)) for name in protected} == protected
    write(target / "SUMMARY.json", {"status": "PASS", "at": datetime.now(timezone.utc).isoformat(),
          "checks": len(checks.actions), "portal_processes": len(checks.processes), "protected": protected,
          "real_quote_private_book": True, "current_formal_changes": 0,
          "ready_receipt": actual["daily_report"]["receipt_id"]})
    print(target / "SUMMARY.json")


if __name__ == "__main__":
    main()
