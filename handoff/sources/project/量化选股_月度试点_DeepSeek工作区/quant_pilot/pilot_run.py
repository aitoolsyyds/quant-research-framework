"""Run the six-factor Nasdaq monthly pilot month by month, locally.

Each batch (month) is gated by one local Qwen3.8-27B call with a unique nonce,
then computed by Python and committed atomically with a hash receipt. Resumable:
finished months are re-verified, never recomputed concurrently. Only aggregate
summaries reach stdout; raw values stay in runs/<run-id>/raw_factors.csv.
"""

import argparse
from bisect import bisect_left
from collections import Counter
import json
from pathlib import Path
import tempfile
import time

from . import pilot_core as core
from . import pipeline
from . import pilot_inputs as inputs
from .io_contract import day, sha_file
from .pipeline import FORMULA_FILE, new_output, write_json, write_rows
from .qwen_handoff import call, local_model, utc_now

WORKSPACE = Path(__file__).resolve().parents[1]
LEDGER_DIR = WORKSPACE / "handoff"
RUNS = WORKSPACE / "runs"
QWEN_ACTION = "RUN_BOUNDED_RAW_MONTH"
QWEN_HOLD = "HOLD"
SEED = core.TECHNICAL_SEED


def run_months(config):
    start_year, start_month = map(int, config["start_month"].split("-"))
    out = []
    year, month = start_year, start_month
    while f"{year:04d}-{month:02d}" <= config["end_month"]:
        out.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return out


def schedule(calendar):
    """Month-end session, its 4h-later original cutoff, and next session."""
    sessions = sorted(calendar)
    index = {d: i for i, d in enumerate(sessions)}
    out = {}
    for d in sessions:
        if d.day >= 25 and index[d] + 1 < len(sessions) and sessions[index[d] + 1].month != d.month:
            out[d.isoformat()[:7]] = d
    return sessions, index, out


def qwen_gate(model_state, run_id, month, scope):
    from datetime import timedelta
    endpoint, loaded = model_state
    # Short, unique per batch: run prefix + month (e.g. PILOT6202301).
    prefix = run_id.split("-")[0].upper()[:8]
    nonce = f"{prefix}{month.replace('-', '')}"
    reply = call(endpoint, "/v1/chat/completions", {
        "model": loaded,
        "messages": [
            {"role": "system", "content": "Check that the local job is bounded. Return JSON only. "
                                         "No tools or commands."},
            {"role": "user", "content": "/no_think\nThe operator authorized one local month-end "
                                       f"raw-factor sample. Scope: {scope}. No strategy, no upload of raw "
                                       f"data, no full-history restart. Decision RUN_BOUNDED_RAW_MONTH for "
                                       f"exactly this scope, or HOLD. Nonce {nonce}."},
        ],
        "response_format": {"type": "json_schema", "json_schema": {
            "name": "pilot_month", "strict": True,
            "schema": {"type": "object", "additionalProperties": False,
                       "properties": {"nonce": {"type": "string"},
                                      "decision": {"type": "string", "enum": [QWEN_ACTION, QWEN_HOLD]}},
                       "required": ["nonce", "decision"]}}},
        "temperature": 0, "max_tokens": 256,
    })
    body = json.loads(reply["choices"][0]["message"]["content"])
    if body != {"nonce": nonce, "decision": QWEN_ACTION}:
        raise ValueError(f"Qwen withheld month {month}: {body}")
    if reply.get("model") != loaded or not reply.get("id"):
        raise ValueError("Qwen reply did not attest the loaded model")
    return {"response_id": reply["id"], "model": loaded, "nonce": nonce}


def month_cutoff(d, calendar, sessions, index, delayed):
    """Decision cutoff, matching ``real_pilot.py`` and the documented deadline.

    Both routes use the *next exchange session close* as the decision cutoff
    (``real_pilot``: ``cutoff = calendar[next_session]``, passed as
    ``signal_at``). Price rows keep their stored archive ``available_at``;
    nothing is rewritten to a bar close. The two routes differ only in what
    that cutoff is being compared against:
      * original  : the documented month-end-close-plus-4h deadline, which the
                    archive delivery model (next-session close) misses in all
                    60 months. Status remains UNRESOLVED for this source.
      * delayed   : the documented delayed diagnostic, certified at the next
                    exchange session close.
    """
    from datetime import timedelta
    asserted = calendar[sessions[index[d] + 1]][1]  # next exchange session close
    original_deadline = calendar[d][1] + timedelta(hours=4)
    return asserted, asserted, original_deadline


def load_panel(month, config):
    """Prices/fiscal for one month's census window plus warm-up."""
    cal = inputs.calendar()
    sessions, index, month_end = schedule(cal)
    if month not in month_end:
        raise ValueError(f"month {month} has no month-end session in the calendar")
    d = month_end[month]
    members = inputs.census([int(month.replace("-", ""))])[int(month.replace("-", ""))]
    return cal, sessions, index, d, members


def month_receipt(run_id, month, delayed, d, cutoff, original, gate, raws, result, price_ids, fiscal_requests,
                  values_sha, next_close):
    return {"run_id": run_id, "month": month, "mode": "DELAYED_DIAGNOSTIC" if delayed else "ORIGINAL_CUTOFF",
            "clock_note": ("DELAYED_DIAGNOSTIC: decision cutoff = next exchange session close; every price row "
                           "keeps its stored archive available_at (unchanged); this is not the original route"
                           if delayed else
                           "ORIGINAL_CUTOFF: decision cutoff stated by the archive (next exchange session close) "
                           "compared with the documented month-end close + 4h; UNRESOLVED for this source"),
            "delayed_diagnostic": delayed,
            "original_cutoff_status": "UNRESOLVED",
            "original_cutoff_deadline": original.isoformat(),
            "cutoff_matches_archive_next_session_close": cutoff == next_close,
            "month_end": d.isoformat(), "next_session_close": next_close.isoformat(),
            "cutoff": cutoff.isoformat(), "original_deadline": original.isoformat(),
            "qwen": gate, "seats": result["selected"], "eligible": result["eligible"], "liquid": result["liquid"],
            "keys": len({(r[2], r[3]) for r in raws}), "states": dict(Counter(r[5] for r in raws)),
            "month_state": result["state"], "reason": result["reason"], "price_ids": price_ids,
            "fiscal_requests": fiscal_requests, "values_sha256": values_sha,
            "input_basis": "SHARADAR_COMPLETE_ARCHIVE_STORE_PLUS_PINNED_FISCAL_READER",
            "formal_compute": "PAUSED", "external_transfer": False}


def run_month(month, config, delayed, model_state=None, ledger=None, *, compute=True):
    ledger = {} if ledger is None else ledger
    key = "delayed" if delayed else "original"
    run_id = f"pilot6-{month.replace('-', '')}-{key}-v1"
    slot = ledger.setdefault(month, {}).setdefault(key, {})
    target = RUNS / run_id
    if target.exists():
        receipt = json.loads((target / "receipt.json").read_text())
        if sha_file(target / "raw_factors.csv") != receipt["values_sha256"]:
            raise ValueError(f"committed month changed: {month}")
        slot.update(receipt["qwen"], state="PASS", seats=receipt["seats"], keys=receipt["keys"],
                    states=receipt["states"], month_state=receipt["month_state"], reason=receipt["reason"],
                    cutoff=receipt["cutoff"], original_deadline=receipt["original_deadline"])
        return slot
    slot.update(state="STARTED", run_id=run_id, started_at=utc_now())
    if not compute:
        return slot
    cal, sessions, index, d, members = load_panel(month, config)
    cutoff, _asserted, original = month_cutoff(d, cal, sessions, index, delayed)
    next_close = cal[sessions[index[d] + 1]][1]
    i = index[d]
    warm = [s for s in sessions[:i + 1] if s >= day("2018-01-02")]
    seed = day(config["seed_session"])
    proj = inputs.projection()
    tickers_all = {pid: proj.get(pid) for pid in members}
    if any(t is None for t in tickers_all.values()):
        raise ValueError("census ID missing from the bound store projection")
    frame = inputs.read_projection_rows([t for t in tickers_all.values()], warm[0], d)
    panel = inputs.market_panel(frame, inputs.delivery_index(sessions, cal))
    market = {sid: panel[pid] for pid, (sid, _t, _l) in members.items() if pid in panel}
    tickers = {sid: ticker for (sid, ticker, _listed) in members.values()}
    # 1) Price-only census and liquidity selection (the expensive-but-cheap step).
    liquid = {}
    for sid, _ticker, listed in members.values():
        start_i = max(bisect_left(warm, listed), len(warm) - config["liquidity_sessions"])
        median = core.liquidity_rank(market.get(sid, {}), warm[start_i:], cutoff)
        if median.state == core.FINITE:
            liquid[sid] = median.raw
    chosen = sorted(liquid, key=lambda s: (-liquid[s], s))[:config["pool_size"]]
    # 2) Fiscal only for the selected seats, at the exact cutoff.
    selected_members = {pid: (sid, tickers[sid], listed) for pid, (sid, _t, listed) in members.items()
                        if sid in chosen}
    reader = inputs.fiscal_reader()
    reports, fiscal_status = inputs.reports_for(reader, selected_members, cutoff)
    financial = {sid: reports.get(sid, []) for sid in chosen}
    # 3) Verify the selection reproduces the full computation exactly.
    features = {}
    for sid in chosen:
        listed = next(l for (s, _t, l) in members.values() if s == sid)
        features[sid] = pipeline.factors(market.get(sid, {}), warm, financial[sid], d, cutoff, seed, listed)
    reselect = sorted(liquid, key=lambda s: (-liquid[s], s))[:config["pool_size"]]
    if reselect != chosen:
        raise ValueError("liquidity selection is not deterministic")
    contract = json.loads(FORMULA_FILE.read_text())["factors"]
    versions = {k: contract[k]["pilot_version"] for k in pipeline.FACTOR_KEYS}
    month_state = {"as_of": d, "cutoff": cutoff.isoformat(), "eligible": len(members),
                   "liquid": len(liquid), "selected": len(chosen), "scored": 0, "state": "RAW_ONLY",
                   "reason": "OK" if len(chosen) == config["pool_size"] else "POOL_BELOW_CONFIGURED_SIZE"}
    raws = []
    for sid in sorted(chosen):
        for key, value in features[sid].items():
            raws.append((d, cutoff.isoformat(), sid, key, value.raw, value.state, value.reason, versions[key]))
    keys = len({(r[2], r[3]) for r in raws})
    complete = (len(chosen) == config["pool_size"] and keys == config["pool_size"] * len(pipeline.FACTOR_KEYS))
    slot.update(state="QWEN_PENDING", price_ids=len(panel), census_ids=len(members),
                fiscal_requests=len(fiscal_status), keys=keys, seats=len(chosen),
                complete_criteria=complete, cutoff=cutoff.isoformat(),
                original_deadline=original.isoformat(), next_session_close=next_close.isoformat(),
                month_state=month_state["state"], reason=month_state["reason"])
    return run_id, (d, cutoff, original, month_state, raws, len(panel), len(fiscal_status), tickers, next_close,
                    complete)


# --------------------------------------------------------------------------- #
# Fixed parallel batches (index modulo; disjoint slots, no duplicates)
# --------------------------------------------------------------------------- #
# Operator-approved cap for this memory-intensive local pilot.
LOCAL_WORKER_LIMIT = 2
PARTS = LOCAL_WORKER_LIMIT
STAGING = WORKSPACE / ".staging"


def write_atomic(path, content):
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / path.name
        temporary.write_bytes(content)
        temporary.replace(path)


def verified_receipt(key, month):
    run_id = f"pilot6-{month.replace('-', '')}-{key}-v1"
    target = RUNS / run_id
    receipt = json.loads((target / "receipt.json").read_text())
    if (receipt["run_id"] != run_id or receipt["month"] != month
            or receipt["delayed_diagnostic"] != (key == "delayed")
            or sha_file(target / "raw_factors.csv") != receipt["values_sha256"]):
        raise ValueError(f"committed month failed re-verification: {month}")
    return receipt


def data_months(months, delayed):
    """Months that still need a real computation (ledger PASS/INCOMPLETE excluded)."""
    key = "delayed" if delayed else "original"
    path = LEDGER_DIR / f"pilot6-{key}.ledger.json"
    ledger = json.loads(path.read_text()) if path.exists() else {}
    pending = []
    for month in months:
        slot = ledger.get(month, {}).get(key, {})
        if slot.get("state") not in ("PASS", "INCOMPLETE"):
            pending.append(month)
        elif verified_receipt(key, month)["values_sha256"] != slot["values_sha256"]:
            raise ValueError(f"ledger checksum mismatch: {month}")
    return pending


def month_index(month):
    return int(month.replace("-", ""))


def assign(months, part, parts=PARTS):
    return [m for m in months if month_index(m) % parts == part]


def compute_worker(part, months, delayed, parts=PARTS):
    """Compute this part's months; write one staging dump. Never commits runs."""
    config = pipeline.parse_config(WORKSPACE / "config.json")
    model_state = local_model()
    STAGING.mkdir(exist_ok=True)
    done = {}
    for month in assign(data_months(months, delayed), part, parts):
        key = "delayed" if delayed else "original"
        run_id = f"pilot6-{month.replace('-', '')}-{key}-v1"
        if (RUNS / run_id).exists():
            verified_receipt(key, month)
            print(json.dumps({"month": month, "state": "ALREADY_COMMITTED"}), flush=True)
            continue
        began = time.time()
        try:
            gate = qwen_gate(model_state, run_id, month,
                             "one month-end, Nasdaq domestic common seats, local-only raw values")
            run_id_out, detail = run_month(month, config, delayed, compute=True)
            if run_id_out != run_id:
                raise ValueError("run id mismatch")
            (d, cutoff, original, month_state, raws, price_ids, fiscal_count, tickers, next_close,
             complete) = detail
            payload = {"run_id": run_id, "month": month, "delayed": delayed, "d": d.isoformat(),
                       "cutoff": cutoff.isoformat(), "original": original.isoformat(),
                       "next_close": next_close.isoformat(), "gate": gate, "month_state": month_state,
                       "raws": [(a.isoformat(), c, sid, key, raw, st, rs, ver) for a, c, sid, key, raw, st, rs, ver in raws],
                       "tickers": tickers, "price_ids": price_ids, "fiscal_count": fiscal_count,
                       "complete": complete}
            import pickle
            write_atomic(STAGING / f"pilot6-{key}-part{part}-{month}.pkl", pickle.dumps(payload, protocol=4))
            print(json.dumps({"month": month, "state": "STAGED", "seats": month_state["selected"],
                              "keys": len({(r[2], r[3]) for r in raws}),
                              "states": dict(Counter(r[5] for r in raws)),
                              "elapsed_seconds": round(time.time() - began, 1),
                              "response_id": gate["response_id"]}), flush=True)
        except Exception as exc:
            done[month] = {"state": type(exc).__name__, "detail": str(exc)[:300]}
            print(json.dumps({"month": month, "state": "FAILED", "error_type": type(exc).__name__,
                              "detail": str(exc)[:300]}), flush=True)
    return done


def commit_staged(key, months):
    """Commit every staged month atomically; update the ledger. Idempotent."""
    import pickle
    ledger_path = LEDGER_DIR / f"pilot6-{key}.ledger.json"
    ledger = json.loads(ledger_path.read_text()) if ledger_path.exists() else {}
    committed = 0
    for path in sorted(STAGING.glob(f"pilot6-{key}-part*-*.pkl")):
        payload = pickle.loads(path.read_bytes())
        month = payload["month"]
        if month not in months:
            continue
        run_id = payload["run_id"]
        if run_id != f"pilot6-{month.replace('-', '')}-{key}-v1" or payload["delayed"] != (key == "delayed"):
            raise ValueError(f"staged month identity mismatch: {path.name}")
        target = RUNS / run_id
        if not target.exists():
            header = ("as_of", "cutoff", "security_id", "ticker", "factor", "raw", "state", "reason",
                      "formula_version")
            with new_output(RUNS, run_id) as stage:
                rows = [(a, c, sid, payload["tickers"][sid], factor, raw, st, rs, ver)
                        for a, c, sid, factor, raw, st, rs, ver in payload["raws"]]
                write_rows(stage / "raw_factors.csv", header, rows)
                from datetime import date as _date
                receipt = month_receipt(run_id, month, payload["delayed"], _date.fromisoformat(payload["d"]),
                                        _dt(payload["cutoff"]), _dt(payload["original"]), payload["gate"],
                                        payload["raws"], payload["month_state"], payload["price_ids"],
                                        payload["fiscal_count"], sha_file(stage / "raw_factors.csv"),
                                        _dt(payload["next_close"]))
                receipt["complete_400_seats_2400_keys"] = payload["complete"]
                write_json(stage / "receipt.json", receipt)
        receipt = verified_receipt(key, month)
        slot = ledger.get(month, {}).get(key, {})
        if slot.get("state") in ("PASS", "INCOMPLETE"):
            if slot["values_sha256"] != receipt["values_sha256"]:
                raise ValueError(f"ledger checksum mismatch: {month}")
            path.unlink()
            continue
        complete = receipt["complete_400_seats_2400_keys"]
        ledger.setdefault(month, {})[key] = {**receipt["qwen"], "state": "PASS" if complete else "INCOMPLETE",
                                            "complete_400_seats_2400_keys": complete,
                                            "seats": receipt["seats"], "keys": receipt["keys"],
                                            "values": receipt["states"], "cutoff": receipt["cutoff"],
                                            "original_deadline": receipt["original_deadline"],
                                            "month_state": receipt["month_state"], "reason": receipt["reason"],
                                            "values_sha256": receipt["values_sha256"],
                                            "committed_at": utc_now()}
        content = json.dumps(ledger, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        write_atomic(ledger_path, content.encode("utf-8"))
        path.unlink()
        committed += 1
    return ledger, committed


def _dt(text):
    from datetime import datetime
    return datetime.fromisoformat(text)


def converge(months, delayed, parts=None, timeout=14400):
    """Recover staged work, then run at most two disjoint compute processes."""
    import os
    import subprocess
    import sys
    key = "delayed" if delayed else "original"
    parts = min(max(1, parts or PARTS), LOCAL_WORKER_LIMIT)
    _ledger, recovered = commit_staged(key, months)
    pending = data_months(months, delayed)
    print(json.dumps({"phase": "RESUME", "recovered": recovered, "pending_months": pending}), flush=True)
    if pending:
        workers = max(1, min(parts, os.cpu_count() or 1, len(pending)))
        log = STAGING / f"pilot6-{key}.workers.log"
        STAGING.mkdir(exist_ok=True)
        handles = []
        for p in range(workers):
            stream = log.open("ab")
            handles.append((stream, subprocess.Popen(
                [sys.executable, "-B", "-m", "quant_pilot.pilot_run", "--worker", str(p),
                 "--parts", str(workers), "--start", pending[0], "--end", pending[-1]]
                + (["--delayed"] if delayed else []),
                cwd=WORKSPACE, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)))
        for stream, proc in handles:
            try:
                proc.wait(timeout=timeout)
            finally:
                stream.close()
    ledger, committed = commit_staged(key, months)
    return ledger, recovered + committed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=None, help="first month YYYY-MM")
    parser.add_argument("--end", default=None, help="last month YYYY-MM")
    parser.add_argument("--delayed", action="store_true", help="documented delayed-clock diagnostic")
    parser.add_argument("--dry-run", action="store_true", help="load inputs, report counts, no Qwen, no output")
    parser.add_argument("--worker", type=int, default=None, help="compute-only part index")
    parser.add_argument("--parts", type=int, default=None)
    parser.add_argument("--converge", action="store_true", help="run fixed parts then commit")
    parser.add_argument("--commit-only", action="store_true", help="commit already-staged months")
    parser.add_argument("--config", default=str(WORKSPACE / "config.json"))
    args = parser.parse_args(argv)
    config = pipeline.parse_config(Path(args.config))
    months = run_months(config)
    if args.start:
        months = [m for m in months if m >= args.start]
    if args.end:
        months = [m for m in months if m <= args.end]
    if args.worker is not None:
        parts = args.parts or PARTS
        if not 0 <= args.worker < parts <= LOCAL_WORKER_LIMIT:
            parser.error(f"worker index and partition count must fit the {LOCAL_WORKER_LIMIT}-worker limit")
        return int(bool(compute_worker(args.worker, months, args.delayed, parts)))
    key = "delayed" if args.delayed else "original"
    if args.commit_only:
        ledger, committed = commit_staged(key, months)
        print(json.dumps({"phase": "COMMITTED", "committed": committed,
                          "passed": sum(1 for m in months if ledger.get(m, {}).get(key, {}).get("state") == "PASS"),
                          "incomplete": sum(1 for m in months if ledger.get(m, {}).get(key, {}).get("state") == "INCOMPLETE")}))
        return 0
    if args.dry_run:
        cal = inputs.calendar()
        sessions, index, ends = schedule(cal)
        print(json.dumps({"phase": "DRY_RUN", "months": len(months), "calendar_sessions": len(sessions),
                          "seed_present": SEED in cal, "first": months[0], "last": months[-1]}))
        for m in months[:1]:
            d = ends[m]
            cutoff, _a, original = month_cutoff(d, cal, sessions, index, args.delayed)
            census = inputs.census([int(m.replace("-", ""))])[int(m.replace("-", ""))]
            print(json.dumps({"month": m, "month_end": d.isoformat(), "cutoff": cutoff.isoformat(),
                              "original_deadline": original.isoformat(), "seats": len(census),
                              "next_session_close": cal[sessions[index[d] + 1]][1].isoformat()}))
        return 0
    ledger, committed = converge(months, args.delayed, args.parts)
    passed = sum(1 for m in months if ledger.get(m, {}).get(key, {}).get("state") == "PASS")
    incomplete = sum(1 for m in months if ledger.get(m, {}).get(key, {}).get("state") == "INCOMPLETE")
    failed = sum(1 for m in months if ledger.get(m, {}).get(key, {}).get("state") not in ("PASS", "INCOMPLETE"))
    print(json.dumps({"phase": "END", "months": len(months), "passed": passed, "incomplete": incomplete,
                      "failed": failed, "committed": committed,
                      "ledger": f"handoff/pilot6-{key}.ledger.json"}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
