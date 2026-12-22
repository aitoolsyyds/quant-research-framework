"""Replay early MCGD prefixes before and at the declared B28 score clock."""
from csv import DictReader
from datetime import datetime, timedelta
import gzip
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import diagnose as D

O = D.O


def cutoff_replay(mod, rt, rec, prefix, cutoff):
    route = dict(rec["accepted_route"], registered_seed_start=prefix[0]["date"].isoformat())
    config = {"fixed_IDs": [124332], "score_at": cutoff.isoformat(),
              "expected_sessions": len(prefix), "endpoint": prefix[-1]["date"].isoformat()}

    def capture(route, config, native, value, state, reason, available, *, component, unit):
        return {"state": state, "value": value, "component": component,
                "declared_latest_input_at": available.isoformat() if available is not None else None}

    single, = rt.adapter.calculate_prepared_rows(rt.b["groups"][route["group"]], config, [route], prefix,
                                                  module=rt.module, checked=mod.checked, row=capture, NUM=D.B28.parent)
    return single


def run():
    O.guard()
    diagnosis, diag_ref = O.record(D.HERE / "ACTUAL_DIAGNOSIS.json")
    case, = (c for c in diagnosis["cases"] if c["source"] == D.MCGD)
    assert (case["bucket"], case["native"]) == (44, 124332)
    anchored = case["analysis"]
    _, reports, _ = D.frozen_data()
    report = reports[44]
    scope = O.refdoc(report["frozen_scope"])
    cal = scope["date_axis"]["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(cal["path"]))
    csv_bytes, _ = O.bytes_pin(Path(cal["path"]), cal)
    days = [r["session_date"] for r in DictReader(gzip.decompress(csv_bytes).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    grouped, saved = D.saved_bucket(report, scope, [124332])
    cutoff = datetime.fromisoformat(scope["date_axis"]["signal_at"])
    meta, = (r for r in scope["sources"] if r["source_id"] == D.MCGD)
    rows, _ = D.original_rows(grouped[124332], cutoff, days, 124332, D.MCGD, saved[124332][1], meta)
    bindings = O.refdoc(diagnosis["b28_original_bindings"])
    raw, _ = O.bytes_pin(Path(diagnosis["b28_component"]["path"]), diagnosis["b28_component"])
    mod = D.module_from_bytes(D.B28 / "component.py", raw, "_clock_exact_b28")
    scores = []
    with mod.isolated():
        rt = mod.Runtime(bindings)
        rec = rt.b["records"][D.MCGD]
        for label in ("first_warm_c_output", "last_finite_update_before_hold", "first_nonfinite_candidate_held"):
            marker = anchored[label]
            prefix = rows[:marker["offset"] + 1]
            ready = max(r["assumed_available_at"] for r in prefix)
            before = ready - timedelta(microseconds=1)
            signal = ready + timedelta(seconds=1)
            before_state = cutoff_replay(mod, rt, rec, prefix, before)
            declared_state = cutoff_replay(mod, rt, rec, prefix, signal)
            assert before_state["state"] == "ASSUMED_TIME_UNAVAILABLE" and before_state["value"] is None
            assert declared_state["state"] == "VALID" and declared_state["value"].hex() == marker["retained"].hex()
            scores.append({"case": label, "observation_day": marker["day"], "prefix_days": len(prefix),
                           "just_before_declared_input_ready": before.isoformat(), "before": before_state,
                           "at_reconstructed_score_clock": signal.isoformat(), "replay": declared_state})
    assert set(O.BODY_OPENS.values()) == {1} and len(O.BODY_OPENS) == 3
    return {"status": "ORIGINAL_B28_PREFIX_DECLARED_CLOCK_BOUNDARIES_REPLAYED", "diagnosis": diag_ref, "rows": scores,
            "actual_historical_publication_and_project_receipt_proven": False, "production_write": False}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2, allow_nan=False))
