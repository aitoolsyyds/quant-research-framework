"""Exercise 04 against the canonical calendar anchor and a separate synthetic full week."""
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys

OUT = Path(__file__).resolve().parent
WAVE = OUT.parent
LANES = WAVE.parents[1]
sys.path[:0] = [str(WAVE), str(LANES / "execution/wave22")]
import moderator_verify_canonical_close_once as checks
from verify_managed_writer import SEED, SETTINGS

sys.path.insert(0, str(checks.ENGINE))
from domains.data_support import close_batches
from domains.historical_performance import managed_batch_close as batch
from domains.historical_performance import managed_week
from domains.user_config import managed_close as native
from performance import document, money, percent

verify = checks.Verify(OUT)
provider_db = checks.ENGINE / "local/data_support/quote_batches.sqlite3"
original = native.registry()
protected = [native.REGISTRY, provider_db, checks.ENGINE / "local/policies.sqlite3"]
before = {str(path): checks.digest(path) for path in protected}
provider = checks.SOURCE


def ref(path):
    return {"path": str(path.relative_to(checks.PROJECT)), "sha256": checks.digest(path)}


def seed(name, opening, first, origin, asset):
    state = OUT / name
    state.mkdir()
    (state / "data_support").mkdir()
    activation = datetime.fromisoformat(opening + "T13:00:00+00:00").date().isoformat()
    source = SEED.replace("2021-11-22", activation).replace("2021-11-23", opening)
    if opening == "2021-11-22":
        raise AssertionError("test seed date overlap")
    source = source.replace("2021-11-24", first).replace("SHARADAR:999990001", asset)
    cmd = [sys.executable, "-B", "-c", source, str(state / "policies.sqlite3"), json.dumps(SETTINGS)]
    process = subprocess.run(cmd, capture_output=True, text=True, check=True, cwd=checks.ENGINE, timeout=25)
    data = json.loads(process.stdout)
    policy, run, events = data["policy"], data["run_id"], data["events"]
    assert events[2]["as_of"] == opening + "T21:00:00Z" and events[-1]["as_of"].startswith(first)
    registry = state / "isolated_registry.json"
    opening_input = {"session_date": opening, "event_upper_seq": 2, "ledger_snapshot_id": events[2]["ledger_id"]}
    approval = {"source_scope": native.CONTROL, "config_sha256": document(data["config"])[1],
                "policy_scope": "value", "policy_id": policy["config_id"], "policy_sha256": document(policy)[1],
                "native_snapshot_ids": {str(row["event_upper_seq"]): row["ledger_id"] for row in events},
                "opening_baseline": opening_input}
    checks.write(registry, {**original, "calendar": origin, "runs": {run: approval}})
    return state, {**data, "run": run, "strategy": data["config"]["strategy_id"], "registry": registry,
                   "approval": approval, "baseline": opening_input}


def deny(*args, reason, **kwargs):
    try:
        batch.native_pair(*args, **kwargs)
    except ValueError as error:
        assert str(error) == reason, error
    else:
        raise AssertionError(reason)


anchor, monday = "2026-12-04", "2026-12-07"
asset = "SHARADAR:198508"
state, actual = seed("real_marks", anchor, monday, original["calendar"], asset)
shutil.copyfile(provider_db, state / "data_support/quote_batches.sqlite3")
actual_cli = ["--registry", actual["registry"]]
refusal = verify.once("official_anchor_rejected_as_daily_close", state, actual, actual_cli, anchor,
                      checks.BATCH_CLOCK, code=2)
assert refusal["status"] == "calendar_anchor_only" and checks.counts(state) == (0, 0, 0)
early = verify.once("actual_quote_not_visible_before_registration", state, actual, actual_cli, monday,
                    checks.previous(checks.BATCH_CLOCK), code=3)
assert early["status"] == "awaiting_05_quote_receipt" and checks.counts(state) == (1, 0, 0)
done = verify.once("actual_first_session_with_opening_baseline", state, actual, actual_cli, monday,
                   checks.BATCH_CLOCK)
assert done["status"] == "completed" and checks.counts(state) == (1, 1, 1)
assert done["native_close"]["status"] == "replayed"
assert done["week"]["missing_sessions"] == [f"2026-12-{n:02}" for n in range(8, 12)]
again = verify.once("actual_repeat_same_report", state, actual, actual_cli, monday, checks.BATCH_CLOCK)
assert done == again
actual_registration = done["daily_report"]["registered_at"]
with verify.serve("actual_boundary_portal", state, actual_cli) as url:
    query = dict(strategy=actual["strategy"], date=monday, run=actual["run"])
    hidden = verify.http("actual_day_before_report_visible", url, **query,
                         reported=checks.previous(actual_registration))
    report = verify.http("actual_day_at_report_visible", url, **query, reported=actual_registration)
    assert hidden["status"] == "not_yet_reported" and report["status"] == "ready"
    row = report["managed_close"]
    assert row["opening_baseline_snapshot_id"] == actual["baseline"]["ledger_snapshot_id"]
    assert row["native_close_snapshot_ids"] == [done["native_close"]["ledger_snapshot_id"]]
    prices = [Decimal(close_batches.valuation_marks(state / "data_support", day=d, as_of=checks.BATCH_CLOCK)["marks"][asset])
              for d in (anchor, monday)]
    start, finish = (Decimal(snapshot["cash"]) + prices[index] * Decimal(snapshot["positions"][asset])
                     for index, snapshot in enumerate((actual["events"][2], actual["events"][-1])))
    assert report["metrics"] == {"opening_nav": money(start), "closing_nav": money(finish),
                                 "net_return_pct": percent(finish / start - 1), "fees": "0.50"}

# Independently reject a premature 03 cutoff and verify the actual first close is the visibility proof.
from unittest.mock import patch
with patch.object(native, "registry", return_value=checks.read(actual["registry"])):
    clock = done["native_close"]["recorded_at"]
    deny(state, actual["run"], monday, checks.previous(clock), True,
         reason="MANAGED_CLOSE_BATCH_NATIVE_RECEIPT_NOT_YET_VISIBLE")
    _, _, pair = batch.native_pair(state, actual["run"], monday, clock, True)
    assert pair[0]["kind"] == batch.OPENING_SETTLE and pair[0]["confirmed_by"]["recorded_at"] == clock
    assert pair[0]["ledger_snapshot_id"] == actual["baseline"]["ledger_snapshot_id"]
    assert "recorded_at" not in pair[0]
bad = checks.read(actual["registry"])
bad["runs"][actual["run"]]["opening_baseline"]["ledger_snapshot_id"] = "f" * 64
with patch.object(native, "registry", return_value=bad):
    deny(state, actual["run"], monday, checks.now(), True, reason="MANAGED_CLOSE_NATIVE_CLOSE_CONTENT_MISMATCH")

# The second fixture uses the prior verified holiday schedule and a synthetic price feed only.
calendar_dir = LANES / "execution/wave11"
authority = checks.read(calendar_dir / "calendar_authority.json")
source = checks.read(calendar_dir / "moderator_recheck/input/calendar.json")["trading_with_anchors"]
anchor, monday = "2021-11-19", "2021-11-22"
sessions = [monday, "2021-11-23", "2021-11-24", "2021-11-26"]
authority_path, schedule_path = OUT / "synthetic_authority.json", OUT / "synthetic_schedule.json"
checks.write(authority_path, {**authority, "start": monday, "end": "2021-11-26", "previous_session": anchor})
checks.write(schedule_path, {"source_authority": ref(authority_path), "cash_core_sessions": [source[d] for d in sessions],
                             "boundary_anchors": {anchor: source[anchor]}})
origin = {"calendar_rows": "cash_core_sessions", "authority": ref(authority_path), "schedule": ref(schedule_path)}
state, test = seed("synthetic_week", anchor, monday, origin, "SHARADAR:999990032")
marks = state / "synthetic_prices.json"
at = checks.now()
checks.write(marks, {d: [{"registered_at": at, "price": str(p)}]
                     for d, p in zip([anchor, *sessions], [100, 102, 103, 104, 106])})
route = ["--registry", test["registry"], "--synthetic-quotes", marks]
gap = verify.once("later_session_requires_prior_actual_close", state, test, route, sessions[1], at, code=3)
assert gap["status"] == "awaiting_prior_native_close" and checks.counts(state) == (0, 0, 0)
daily = [verify.once("synthetic_boundary_day_" + day, state, test, route, day, at) for day in sessions]
assert daily[-1]["week"]["status"] == "ready" and checks.counts(state) == (4, 4, 4)
assert daily[-1]["scheduled_close_at"] == "2021-11-26T18:00:00Z"
with verify.serve("synthetic_boundary_portal", state, route) as url:
    q = dict(strategy=test["strategy"], date=monday, period="week", run=test["run"])
    visibility = daily[-1]["daily_report"]["registered_at"]
    pending = verify.http("synthetic_week_before_final_day_publication", url, **q, reported=checks.previous(visibility))
    week = verify.http("synthetic_week_exact_final_day_publication", url, **q, reported=visibility)
    assert pending["missing_sessions"] == [sessions[-1]] and pending["metrics"] is None
    assert week["managed_week"]["opening_snapshot_id"] == test["baseline"]["ledger_snapshot_id"]
    assert week["managed_week"]["opening_basis"] == "approved_opening_settle_pinned_by_first_daily_report"
    assert len(week["managed_week"]["daily_dependencies"]) == 4
    assert week["metrics"] == {"opening_nav": "999.00", "closing_nav": "1016.50",
                               "net_return_pct": percent(Decimal("1016.50") / Decimal("999.00") - 1), "fees": "0.50"}
    assert week["ledger_snapshot_id"] == daily[-1]["native_close"]["ledger_snapshot_id"]
    next_day = verify.http("later_daily_preserves_two_native_closes", url, strategy=test["strategy"],
                           date=sessions[1], reported=visibility, run=test["run"])
    assert "opening_baseline_snapshot_id" not in next_day["managed_close"]
    assert next_day["managed_close"]["native_close_snapshot_ids"] == [
        daily[0]["native_close"]["ledger_snapshot_id"], daily[1]["native_close"]["ledger_snapshot_id"]]

assert before == {str(path): checks.digest(path) for path in protected}
checks.write(OUT / "summary.json", {"status": "PASS", "verified_at": datetime.now(timezone.utc).isoformat(),
        "actual_receipt": done["daily_report"]["receipt_id"], "actual_day_metrics": report["metrics"],
        "actual_week_missing": done["week"]["missing_sessions"], "synthetic_week_metrics": week["metrics"],
        "synthetic_week_opening_snapshot": week["managed_week"]["opening_snapshot_id"],
        "checks": len(verify.actions), "protected_store_and_authority_hashes": before,
        "source_hashes": {str(path): checks.digest(Path(path)) for path in (batch.__file__, managed_week.__file__)}})
print(f"PASS {len(verify.actions)} canonical CLI or HTTP checks plus exact 03 binding checks")
