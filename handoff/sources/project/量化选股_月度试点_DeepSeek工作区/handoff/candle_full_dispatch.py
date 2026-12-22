"""Run and reconcile all 61 daily candles in the prior-month Nasdaq 400 rosters."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import fcntl
import gzip
from hashlib import sha256
from inspect import getsource
import json
from pathlib import Path
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster
from candle_boundary_rules import BOUNDARY_RULES
from quant_pilot.pilot_inputs import calendar, delivery_index
from quant_pilot.price265_workspace import WorkspaceRuntime


@dataclass(frozen=True)
class Shard:
    period: str
    offset: int
    count: int
    legacy: bool

    @property
    def name(self):
        lane = "candle8" if self.legacy else "candle53"
        return f"{lane}-{self.period}-offset{self.offset}-n{self.count}-month"

    @property
    def root(self):
        return ROOT / "runs" / self.name


def shards():
    periods = [f"{year}{month:02d}" for year in range(2025, 2020, -1) for month in range(1, 13)]
    # Keep both real eight-stock receipts in the full-matrix partition.
    for period in periods:
        blocks = [(0, 8), (8, 42)] if period == "202501" else [(0, 50)]
        blocks.extend((offset, 50) for offset in range(50, 400, 50))
        yield from (Shard(period, offset, count, lane) for offset, count in blocks for lane in (True, False))


def checked_summary(job):
    receipt = json.loads((job.root / "receipt.json").read_text())
    assert receipt["period"] == job.period and receipt["target_securities"] == job.count
    assert receipt["roster_basis"] == "PREVIOUS_MONTH_KNOWN_TARGET_POOL"
    assert receipt["raw_sha256"] == hash_file(job.root / "raw.jsonl.gz")
    assert not receipt["actual_publication_proven"]
    return receipt


def launch(job):
    if (job.root / "receipt.json").exists():
        return checked_summary(job)
    while True:
        result = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                capture_output=True, text=True, check=False)
        if result.returncode != 0 or not result.stdout.strip().isdigit() or int(result.stdout) <= 1:
            break
        time.sleep(15)
    invocation = [sys.executable, "-B", str(ROOT / "handoff/candle53_cohort.py"), job.period,
                  "--offset", str(job.offset), "--count", str(job.count)]
    if job.legacy:
        invocation.append("--legacy")
    result = subprocess.run(invocation, cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout or f"exit {result.returncode}")
    return checked_summary(job)


def atomic_json(path, content):
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False, encoding="utf-8") as stream:
        json.dump(content, stream, ensure_ascii=False, indent=2)
    Path(stream.name).replace(path)


def verify_shard(job, receipt, routes, quotes, allowed_ids, collect_exceptions):
    states, by_source, keys, exceptions = Counter(), defaultdict(Counter), set(), []
    path = job.root / "receipt.json"
    with gzip.open(job.root / "raw.jsonl.gz", "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            sid, day = row["source_id"], row["period_id"]
            native = int(row["security_id"].split(":")[1])
            assert native in allowed_ids and row["signal_available_at"] == quotes[day]
            key = day, native, sid
            assert key not in keys and sid in routes
            assert row["project_version"] == routes[sid]["project_version"]
            assert row["component_id"] in routes[sid]["outputs"]
            status, value = row["status"], row["raw"]
            assert status in {"FINITE", "SOURCE_NULL", "HELD_INDEPENDENT_DISAGREEMENT"}
            assert (value is not None) == (status == "FINITE")
            assert value is None or type(value) is int
            keys.add(key)
            states[status] += 1
            by_source[sid][status] += 1
            if collect_exceptions and status != "FINITE":
                exception = {k: row[k] for k in ("source_id", "component_id", "security_id", "period_id",
                                                  "status", "reason_codes")}
                exception["evidence"] = str(path.relative_to(ROOT))
                if status == "HELD_INDEPENDENT_DISAGREEMENT":
                    exception["native_result"] = row["native_result"]
                    exception["independent_result"] = row["independent_result"]
                    exception["follow_up"] = "RESOLVE_NATIVE_OR_INDEPENDENT_RULE_DISAGREEMENT"
                else:
                    exception["follow_up"] = "VERIFY_REQUIRED_OHLC_BAR_OR_WARMUP_COVERAGE"
                exceptions.append(exception)
    assert len(keys) == receipt["expected_keys"] == len(quotes) * len(allowed_ids) * len(routes)
    assert states == receipt["result_states"]
    assert {sid: counts["HELD_INDEPENDENT_DISAGREEMENT"] for sid, counts in by_source.items()
            if counts["HELD_INDEPENDENT_DISAGREEMENT"]} == receipt["unresolved_by_source"]
    return {"states": dict(states), "by_source": dict(by_source), "exceptions": exceptions}


def verify(detail_stream=None):
    runtime = WorkspaceRuntime()
    routes = {
        label: {sid: route for sid, route in runtime.c.frozen.ROUTES.items()
                if runtime.c.SPEC["groups"][route["group"]]["technical_kind"] == label}
        for label in ("v3", "v4")
    }
    sessions = calendar()
    delivery = delivery_index(sorted(sessions), sessions)
    month_dates = defaultdict(dict)
    for day, lock in delivery.items():
        if 2021 <= day.year <= 2025:
            month_dates[day.strftime("%Y%m")][day.isoformat()] = lock.isoformat()
    month_rosters = {p: daily_price_roster(p) for p in month_dates}
    state, missing, unresolved, receipts = Counter(), Counter(), Counter(), {}
    by_source = {sid: Counter() for definitions in routes.values() for sid in definitions}
    assert len(by_source) == 61
    if detail_stream is not None:
        cache = ROOT / "runs/candle61-shard-audit"
        cache.mkdir(exist_ok=True)
        audit_hash = sha256(getsource(verify_shard).encode()).hexdigest()
    for job in shards():
        ids, roster_hash, period, _ = month_rosters[job.period]
        allowed_ids = set(ids[job.offset:job.offset + job.count])
        quotes = month_dates[job.period]
        expected_routes = routes["v3" if job.legacy else "v4"]
        expected = len(quotes) * job.count * len(expected_routes)
        path = job.root / "receipt.json"
        if not path.exists():
            missing[job.period] += expected
            for sid in expected_routes:
                by_source[sid]["UNCOMMITTED"] += len(quotes) * len(allowed_ids)
            continue
        receipt = checked_summary(job)
        assert (receipt["target_days"], receipt["roster_sha256"], receipt["roster_period"]) == (len(quotes), roster_hash, period)
        assert set(receipt["source_ids"]) == set(expected_routes)
        assert expected == receipt["expected_keys"]
        receipts[job.name] = hash_file(path)
        if detail_stream is None:
            audited = verify_shard(job, receipt, expected_routes, quotes, allowed_ids, False)
        else:
            cached_path = cache / f"{job.name}.json"
            axis = [sorted(allowed_ids), quotes, {sid: (r["project_version"], r["outputs"])
                                                   for sid, r in expected_routes.items()}]
            pins = {"receipt_sha256": receipts[job.name], "audit_sha256": audit_hash,
                    "axis_sha256": sha256(json.dumps(axis, sort_keys=True).encode()).hexdigest()}
            cached = json.loads(cached_path.read_bytes()) if cached_path.is_file() else {}
            if cached.get("pins") == pins:
                audited = cached["audit"]
            else:
                audited = verify_shard(job, receipt, expected_routes, quotes, allowed_ids, True)
                atomic_json(cached_path, {"pins": pins, "audit": audited})
            assert len(audited["exceptions"]) == expected - audited["states"].get("FINITE", 0)
            for exception in audited["exceptions"]:
                detail_stream.write(json.dumps(exception, ensure_ascii=False) + "\n")
        assert audited["states"] == receipt["result_states"]
        state.update(audited["states"])
        unresolved.update(receipt["unresolved_by_source"])
        for sid, counts in audited["by_source"].items():
            assert sum(counts.values()) == len(quotes) * len(allowed_ids)
            by_source[sid].update(counts)
    total = state.total() + missing.total()
    assert total == 30622000
    assert all(tally.total() == 502000 for tally in by_source.values())
    result = {"target_keys": total, "covered_keys": state.total(), "verified_keys": state.total() - unresolved.total(),
              "states": state, "missing_keys_by_month": missing, "unresolved_by_source": unresolved,
              "roster_basis": "PREVIOUS_MONTH_KNOWN_TARGET_POOL", "actual_historical_publication_verified": False,
              "receipt_sha256": receipts}
    if detail_stream is not None:
        result["by_source"] = by_source
        return result
    atomic_json(ROOT / "handoff/61项蜡烛图归档总对账.json", result)
    print(json.dumps({k: v for k, v in result.items() if k != "receipt_sha256"}, ensure_ascii=False), flush=True)
    return int(missing.total() > 0 or unresolved.total() > 0)


def verify_detail():
    handoff = ROOT / "handoff"
    detail = handoff / "61项蜡烛图留空与待核.jsonl.gz"
    with NamedTemporaryFile(dir=handoff, delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        with gzip.open(staged, "wt", encoding="utf-8", compresslevel=3) as stream:
            result = verify(stream)
        staged.replace(detail)
    finally:
        staged.unlink(missing_ok=True)
    proof = handoff / "蜡烛图浮点边界复核.json"
    if proof.is_file():
        adopted = adopt_float_boundary(result, detail, proof)
        result["verified_boundary_overlays"] = {"path": str(proof.relative_to(ROOT)),
                                                "sha256": hash_file(proof), "keys": adopted}
    result["exception_evidence"] = {"path": str(detail.relative_to(ROOT)), "sha256": hash_file(detail),
                                    "source_null": result["states"].get("SOURCE_NULL", 0),
                                    "unresolved": sum(result["unresolved_by_source"].values()),
                                    "original_disagreements": result.get("original_disagreements", 0)}
    atomic_json(handoff / "61项蜡烛图Section明细对账.json", result)
    print(json.dumps({k: result[k] for k in ("target_keys", "covered_keys", "verified_keys", "states",
                                            "exception_evidence")}, ensure_ascii=False), flush=True)
    return int(result["verified_keys"] != result["target_keys"])


def adopt_float_boundary(result, detail, proof):
    def key(row):
        return row["period_id"], row["security_id"], row["source_id"], row["component_id"]

    original = result["states"].get("HELD_INDEPENDENT_DISAGREEMENT", 0)
    result["original_disagreements"] = original
    records = json.loads(proof.read_bytes())["proved"]
    remaining = {key(row): row for row in records}
    assert len(remaining) == len(records)
    adopted = 0
    with gzip.open(detail, "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            if row["status"] != "HELD_INDEPENDENT_DISAGREEMENT" or key(row) not in remaining:
                continue
            resolved = remaining.pop(key(row))
            binary, rational, _, reason = BOUNDARY_RULES[resolved["source_id"]]
            assert resolved["status"] == "FINITE"
            assert row["evidence"] == resolved["receipt"]
            assert result["receipt_sha256"][Path(row["evidence"]).parent.name] == resolved["receipt_sha256"]
            assert row["native_result"] == ["FINITE", resolved["raw"]] == ["FINITE", binary]
            assert row["independent_result"] == ["FINITE", resolved["rational_predicate"]] == ["FINITE", rational]
            assert resolved["double_precision_predicate"] == binary
            assert resolved["reason"] == reason
            for tally in (result["states"], result["by_source"][row["source_id"]]):
                tally["HELD_INDEPENDENT_DISAGREEMENT"] -= 1
                tally["FINITE"] += 1
            result["unresolved_by_source"][row["source_id"]] -= 1
            adopted += 1
    assert not remaining and adopted <= original
    result["verified_keys"] += adopted
    return adopted


def run():
    lock_path = ROOT / "runs/.candle61-dispatch.lock"
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        queue = list(shards())
        counts, failures = Counter(), {}
        heartbeat = ROOT / "runs/candle61-progress.json"
        with ThreadPoolExecutor(max_workers=7) as workers:
            pending = {workers.submit(launch, item): item for item in queue}
            for next_result in as_completed(pending):
                item = pending[next_result]
                try:
                    report = next_result.result()
                    counts.update(report["result_states"])
                except Exception as error:
                    failures[item.name] = str(error)
                checkpoint = {"expected_shards": len(pending), "progressed_shards": sum(f.done() for f in pending),
                              "row_states": counts, "failures": failures, "last_observed_shard": item.name}
                atomic_json(heartbeat, checkpoint)
        return verify() or int(bool(failures))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--verify-only", action="store_true")
    modes.add_argument("--verify-detail", action="store_true")
    args = parser.parse_args()
    raise SystemExit(verify_detail() if args.verify_detail else verify() if args.verify_only else run())
