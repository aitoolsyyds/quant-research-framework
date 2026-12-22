"""Independently verify and supply the final seven frozen monthly market indicators."""

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import date
import fcntl
from functools import partial
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_monthly_legacy import MARKET7
from audit_monthly_market7 import archive_folder, run as audit_prior
from calculation527.catalog import NATIVE, registry
from candle53_cohort import typed_quotes
from fiscal_independent_202503 import checked
from monthly_jkp_first import ROOT, sha
from monthly_nominal_cohort import yearscope
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import load_module


BRIDGE = NATIVE.parent / "C_REAL月窗与市场56共享接入_v45"
ORACLE = NATIVE.parent / "A_B53首批61独立验收_v65/oracle.py"
INDEPENDENT_HL = NATIVE.parent / "B_市场量价四项独立审查_v1/recompute.py"
FROZEN = {
    ORACLE: "0ee96728e361bc59cd3567289c4b8a9a0cf639816280ad03caffa292c1536124",
    INDEPENDENT_HL: "ee4b0284ea53d0eb9113e1a57ce83221b0cf9f15cc51d66928969dbc16b79091",
    BRIDGE / "delivery_manifest.json": "e22f691d2a67cf71052c82c88b612826e254c3808210d1b082c5a756e1b72b2b",
}
FIELDS = ("high", "low", "close", "closeadj", "volume")


def month_hl(independent_hl, month, rows):
    """Evaluate only this month's HL values, starting from the last needed anchor."""
    start = next((i for i, row in enumerate(rows) if row["session_date"].startswith(month)), len(rows))
    if start == len(rows):
        return []
    # The exact oracle carries the latest nonzero-volume strict high-low
    # range into repairs. A day's formula uses only its immediately prior
    # observed bar after repair. Replaying from an anchor at or before that
    # bar therefore preserves both state variables seen by the first output.
    seed = next((i for i in range(start - 1, -1, -1)
                 if rows[i]["volume"] != 0 and rows[i]["high"] > rows[i]["low"] > 0), 0)
    return independent_hl(rows[seed:])


def bind():
    for path, digest in FROZEN.items():
        assert sha(path) == digest
    specs = {sid: item for sid, item in registry() if sid in MARKET7}
    manifest = json.loads((BRIDGE / "delivery_manifest.json").read_text())
    bridge, = (pin for pin in manifest["files"] if Path(pin["path"]).name == "bridge.py")
    native = load_module("_market7_native", checked(bridge))
    oracle = load_module("_market7_independent", ORACLE)
    hl = load_module("_market7_hl_independent", INDEPENDENT_HL)
    contracts = {}
    for sid, spec in specs.items():
        assert spec["components"] == ["raw"]
        declared = native.PLAN["economic8"].get(sid) or native.PLAN["monthly48"][sid]
        contracts[sid] = {"source_version": native.PLAN["mapping"][sid]["source_version"],
                          "project_version": spec["current_version"], "parameters": declared["parameters"],
                          "unit": declared.get("unit", "bound project units"),
                          "input_fields": spec["required_roles"]}
    return native, oracle, hl.independent_hl, contracts


def load_prior(year, period, ids):
    receipt = audit_prior(year)
    raw = archive_folder(year) / "candidates.jsonl.gz"
    assert sha(raw) == receipt["candidate_sha256"]
    with gzip.open(raw, "rt", encoding="utf-8") as source:
        rows = {(r["native_security_id"], r["source_id"]): r for r in map(json.loads, source)
                if r["period_id"] == period and r["native_security_id"] in ids}
    assert set(rows) == {(n, sid) for n in ids for sid in MARKET7}
    return rows, receipt["candidate_sha256"]


def bind_quotes(ids, endpoint, calendar, ready, masks):
    manifest = pilot_inputs.store_manifest()
    quotes = typed_quotes(ids, min(calendar), endpoint, manifest, FIELDS)
    histories = defaultdict(dict)
    fingerprint = sha256()
    off_session = 0
    for (n, daily), quote in sorted(quotes.items()):
        if daily not in ready:
            off_session += 1
            continue
        assert isinstance(quote["field_issue_mask"], int) and quote["source_row_id"] >= 0
        assert quote["bar_close_at"] == calendar[daily][1] and quote["available_at"] == ready[daily]
        fingerprint.update(json.dumps([n, daily, quote], default=str, sort_keys=True).encode("utf-8") + b"\n")
        row = {k: quote[k] for k in FIELDS}
        row.update(mask=quote["field_issue_mask"], clock=quote["available_at"], ordinal=quote["source_row_id"])
        histories[n][daily.isoformat()] = row
    assert set(histories) <= set(ids)
    return histories, {"snapshot_id": manifest["snapshot_id"], "input_sha256": fingerprint.hexdigest(),
                       "typed_rows": len(quotes), "excluded_non_session_rows": off_session, "field_masks": masks}


def native_scope(engine, security, observations, dates, ready, masks):
    typed = {}
    for d, row in observations.items():
        state = {k: row[k] for k in FIELDS}
        state.update(session_date=d, field_issue_mask=row["mask"], source_observation_present=True,
                     native_key_state="EXACT_SNAPSHOT_JOIN", assumed_available_at=row["clock"],
                     _locator=f"COMPLETE_SOURCE_ROW:{row['ordinal']}")
        for field in FIELDS:
            value = row[field]
            state[field + "_purpose_quality_ready"] = (
                value is not None and math.isfinite(value) and (value >= 0 if field == "volume" else value > 0)
            )
        typed[d] = state
    engine.cal = dates
    engine.daily = {security: list(typed.values())}
    engine.rowlookup = {
        (security, d): typed.get(d, {"source_observation_present": False, "assumed_available_at": ready[d],
                                    "_locator": f"KNOWN_ABSENT:{security}:{d}"})
        for d in dates
    }
    engine.pc = object.__new__(engine.m.DailyPContext)
    engine.pc.rows = {}
    for d, row in typed.items():
        if engine.m.month_number(d[:7]) < engine.m.month_number(dates[-1][:7]) - 11:
            continue
        dep = engine.dep(row, "close")
        value = row["close"]
        mask = row["field_issue_mask"]
        proof = value is None and mask & 8 and not mask & (masks["close"] ^ 8)
        state = "VALID" if engine.good(row, "close") else "PROVED_SOURCE_NULL" if proof else "HELD"
        engine.pc.rows[security, d] = dict(dep, security_id=security, date=d, state=state,
                                           value=value if state == "VALID" else None, origin="REAL",
                                           null_proof="REAL_ARROW_NULL_AND_ONLY_MISSING_P_FLAG" if proof else None)


def run(period, offset, count):
    out = ROOT / "runs" / f"monthly-market7-{period}-offset{offset}-n{count}"
    locks = out.parent / ".monthly-market7-locks"
    locks.mkdir(exist_ok=True)
    with (locks / out.name).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return run_locked(out, period, offset, count)


def run_locked(out, period, offset, count):
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert receipt["raw_sha256"] == sha(out / "rows.jsonl.gz")
        return receipt
    year = int(period[:4])
    rosters, ends, cutoffs, calendar = yearscope(year)
    all_ids, roster_sha = rosters[period]
    ids = all_ids[offset:offset + count]
    assert len(ids) == count and ids
    endpoint, cutoff = ends[period], cutoffs[period]
    month = endpoint.isoformat()[:7]
    old, old_sha = load_prior(year, period, set(ids))
    native, oracle, independent_hl, contracts = bind()
    native.PLAN.update(period=period, month=month, signal=cutoff.isoformat(), long_id=None)
    engine = native.Engine()
    engine.test_only = False
    dates = sorted(calendar)
    ready = pilot_inputs.delivery_index(dates, calendar)
    assert ready[endpoint] == cutoff
    histories, source = bind_quotes(ids, endpoint, calendar, ready, oracle.MASK)
    days = [d.isoformat() for d in dates if d <= endpoint]
    close_by_day = {d.isoformat(): calendar[d][1] for d in dates if d <= endpoint}
    ready_by_day = {d.isoformat(): at for d, at in ready.items() if d <= endpoint}
    calc_dates = days[max(0, bisect_left(days, month + "-01") - 1):bisect_right(days, endpoint.isoformat())]
    schedule = {"observation_endpoint": endpoint.isoformat(), "period_id": period, "score_at": cutoff.isoformat()}

    class Scope(oracle.Scope):
        def locator(self, day, field):
            quote = self.rows.get(day)
            return (f"COMPLETE_SOURCE_ROW:{quote['ordinal']}:{field}" if quote is not None
                    else f"KNOWN_ABSENT:{self.pid}:{day}:{field}")

    states, methods = Counter(), Counter()
    with TemporaryDirectory(dir=out.parent) as temporary:
        stage = Path(temporary) / "result"
        stage.mkdir()
        raw = stage / "rows.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8") as stream:
            for n in ids:
                security = f"SHARADAR:{n}"
                history = histories[n]
                native_scope(engine, security, history, calc_dates, ready_by_day, oracle.MASK)
                scope = Scope(n, (close_by_day, ready_by_day, {}, {}), days, history, ({}, {}), schedule,
                              {"independent_hl": partial(month_hl, independent_hl, month)}, contracts)
                for sid in MARKET7:
                    candidate = old[n, sid]
                    matched = candidate["audit"] == "MATCHED_PRIOR_CLOCK_AND_ENDPOINT"
                    keep = matched and candidate["old_status"] == "FINITE" and candidate["old_independent_sample"]
                    observed = candidate["old_raw"] if matched else None
                    state = candidate["old_status"] if matched else None
                    details = {}
                    if keep:
                        method = "REUSED_SIGNED_INDEPENDENT_SAMPLE"
                    else:
                        expect = scope.calculate(sid)
                        if matched:
                            method = "REUSED_OLD_VALUE_AFTER_INDEPENDENT_COMPARISON"
                        else:
                            made = engine.calculate(sid, n)
                            assert made["project_version"] == contracts[sid]["project_version"]
                            observed, state = made["raw"], made["status"]
                            method = "CALCULATED_CURRENT_KERNEL_AND_INDEPENDENT_COMPARISON"
                            if state != "FINITE":
                                details["native_reason"] = made["reason"]
                        answer = expect["raw_value"]
                        value_agrees = (observed is None and answer is None or observed is not None and answer is not None
                                        and math.isclose(observed, answer, rel_tol=1e-10, abs_tol=1e-12))
                        if state != expect["state"] or not value_agrees:
                            details.update(observed=[state, observed], independent=[expect["state"], answer])
                            state, observed, method = "HELD_INDEPENDENT_DISAGREEMENT", None, "UNRESOLVED"
                        details.update(independent_reason=expect["reason"], dependency_set=expect["leaf_locator_set"])
                        if state != "FINITE":
                            details["independent_inputs_summary"] = expect["details"]
                    record = {**candidate, "raw": observed, "state": state, "method": method, **details}
                    states[state] += 1
                    methods[method] += 1
                    stream.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
        assert states.total() == methods.total() == len(ids) * len(MARKET7)
        receipt = {"period": period, "expected_keys": states.total(), "matched_keys": states.total() - methods["UNRESOLVED"],
                   "states": states, "methods": methods, "roster_sha256": roster_sha, "prior_sha256": old_sha,
                   "typed_input": source, "raw_sha256": sha(raw),
                   "frozen_inputs": {str(path): digest for path, digest in FROZEN.items()},
                   "independent_hl_replay": "KEEP_LAST_REPAIR_ANCHOR_AND_PREVIOUS_OBSERVATION",
                   "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("period")
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--count", type=int, default=8)
    args = parser.parse_args()
    report = run(args.period, args.offset, args.count)
    print(json.dumps({k: report[k] for k in ("period", "expected_keys", "matched_keys", "states", "methods")},
                     ensure_ascii=False))
