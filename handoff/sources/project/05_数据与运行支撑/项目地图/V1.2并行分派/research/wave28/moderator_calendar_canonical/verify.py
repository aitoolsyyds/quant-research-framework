"""Prove the released expiry calendar against actual local receipt and isolated ledger."""
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
import json
import subprocess
import sys

output = Path(__file__).resolve().parent
lanes = output.parents[2]
project = lanes.parents[2]
portal = project / "05_数据与运行支撑/Investment_OS_2.0"
sys.path[:0] = [str(portal), str(lanes / "research/wave28"), str(lanes / "execution/wave22")]

import close_binding
import verify_managed_writer as control
from domains.user_config import managed_close as ledger
from domains.historical_performance import managed_close as performance


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def deny(call, reason):
    try:
        call()
    except ValueError as exc:
        assert str(exc) == reason, (str(exc), reason)
        return reason
    raise AssertionError(reason)


registry = ledger.registry()
catalog = performance.catalog()
seals = {str(path): sha(path) for path in (ledger.REGISTRY, performance.CATALOG, close_binding.CSV)}
normal = ledger.sessions(registry["calendar"])
ledger_days = ledger.sessions(registry["calendar"], include_previous=True)
report_days = performance.verified_calendar(catalog, include_previous=True)
assert ledger_days == report_days and {day: ledger_days[day] for day in normal} == normal
assert set(report_days) - set(normal) == {"2026-12-04"}
assert not set(report_days) & {"2026-12-28", "2026-12-05", "2026-12-06"}
quote, binding = close_binding.source_points("2026-12-08T05:23:50.067668Z")
assert len(quote["points"]) == 2 and binding["row_count"] == 4
performance.validate_quote_clocks(quote, report_days)
clock_denial = deny(
    lambda: performance.validate_quote_clocks({**quote, "received_at": "2026-12-07T20:59:59Z"}, report_days),
    "MANAGED_CLOSE_RECEIPT_BEFORE_QUOTE",
)
real_as_of_denial = deny(lambda: close_binding.source_points("2026-12-08T05:23:50.067667Z"), "CLOSE_05_BATCH_NOT_YET_RECEIVED")
assert registry["runs"] == {} and catalog["current_sources"] == {}
for source_id, entry in catalog["historical_controls"].items():
    assert performance.select_source(source_id, entry["run_id"], entry["session_date"], historical=True) == entry

state = output / ("state_" + datetime.now(timezone.utc).strftime("%H%M%S%f"))
state.mkdir()
db = state / "policies.sqlite3"
proc = subprocess.run([sys.executable, "-B", "-c", control.SEED, str(db), json.dumps(control.SETTINGS)],
                      cwd=portal, text=True, capture_output=True, check=True, timeout=30)
fixture = json.loads(proc.stdout)
run_id = fixture["run_id"]
policy_id = fixture["policy"]["config_id"]
events = fixture["events"]
prepared = {run_id: {"source_scope": ledger.CONTROL,
                    "config_sha256": ledger.document(fixture["config"])[1],
                    "policy_scope": "value", "policy_id": policy_id,
                    "policy_sha256": ledger.document(fixture["policy"])[1],
                    "native_snapshot_ids": {str(e["event_upper_seq"]): e["ledger_id"] for e in events},
                    "opening_baseline": {"session_date": control.DAYS[0], "event_upper_seq": 2,
                                         "ledger_snapshot_id": events[2]["ledger_id"]}}}
authority = {"market":"XNYS", "previous_session":control.DAYS[0]}
core_rows = [{"date": day, "close_at": control.CLOSES[day],
              "close_type": "early" if day == control.DAYS[2] else "regular"} for day in control.DAYS]
origin = {"schedule":{"sha256":"control-schedule"}, "authority":{"sha256":"control-authority"},
          "calendar_rows":"cash_core_sessions"}
schedule = {"source_authority":origin["authority"], "cash_core_sessions":core_rows[1:],
            "boundary_anchors":{control.DAYS[0]:core_rows[0]}}
def refs(ref):
    return schedule if ref == origin["schedule"] else authority

store = ledger.replay.shared_store(db)
def close(day, *, snapshot=events[-1]["ledger_id"], read_only=False):
    return ledger.finish(store, run_id, day, control.CLOSES[day], policy_id, snapshot, read_only=read_only)

original_denial = deny(lambda: close(control.DAYS[1]), "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN")
with patch.object(ledger, "registry", return_value={**registry,"calendar":origin,"runs":prepared}), patch.object(ledger, "reference", side_effect=refs):
    anchor_denial = deny(lambda: close(control.DAYS[0]), "MANAGED_CLOSE_NOT_TRADING_SESSION")
    gap_denial = deny(lambda: close(control.DAYS[2]), "MANAGED_CLOSE_PREVIOUS_TRADING_DAY_REQUIRED")
    first = close(control.DAYS[1])["receipt"]
    assert first["previous_session_date"] == control.DAYS[0]
    assert first["previous_close_ledger_id"] == events[2]["ledger_id"]
    assert close(control.DAYS[1])["receipt"] == first
    assert close(control.DAYS[1], read_only=True)["receipt"] == first
    second = close(control.DAYS[2], snapshot=first["ledger_snapshot_id"])["receipt"]
    assert second["previous_close_ledger_id"] == first["ledger_snapshot_id"]
    assert second["closed_at"] == "2021-11-26T18:00:00Z"
    schedule["boundary_anchors"] = {}
    invalid_anchor_denial = deny(lambda: ledger.sessions(origin, include_previous=True),
                                "MANAGED_CLOSE_CALENDAR_PREVIOUS_SESSION_MISMATCH")
assert all(sha(Path(path)) == digest for path, digest in seals.items())
result = {"status": "PASS", "checked_at_utc":datetime.now(timezone.utc).isoformat(),
          "source_files": {str(Path(m.__file__)):sha(Path(m.__file__)) for m in (ledger, performance)},
          "real_quote_row_count":binding["row_count"], "quote_days":list(ledger_days)[:2],
          "real_local_received_at":binding["received_at"], "official_core_sessions":len(normal),
          "calendar_same_between_03_and_04":True,
          "historical_catalog_entries_revalidated":len(catalog["historical_controls"]),
          "original_run_count":len(registry["runs"]), "original_active_source_count":len(catalog["current_sources"]),
          "isolated_03_first_session_wrote_closed_receipt":first["session_date"],
          "isolated_03_next_session_used_prior_receipt":second["session_date"],
          "isolated_03_same_receipt_on_replay_and_read":True,
          "denials":[clock_denial,real_as_of_denial,original_denial,anchor_denial,gap_denial,invalid_anchor_denial],
          "production_inputs_equal_before_after":seals, "isolated_db":str(db)}
(output/"readback.json").write_text(json.dumps(result, ensure_ascii=False, indent=2)+"\n")
print(f"PASS {len(normal)} core sessions, 4 real quotes, 2 isolated close receipts, {len(result['denials'])} denials")
