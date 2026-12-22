"""Run the approved bounded batches of model-free price diagnostics."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

WORKSPACE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSPACE))
OUTPUT = WORKSPACE / "runs" / "price8-first-202501-02"
MONTHS = {"2025-01": "202412", "2025-02": "202501"}
SOURCES = ["TALIB::DONCHIAN", "TALIB::TYPPRICE", "TALIB::WCLPRICE", "TALIB::AVGPRICE"]
SKIP_EXISTING_SOURCE_MONTH = False
FILL_SAMPLE_MONTHS = False
CHECK_EXISTING_STOCKS = False
CLOSED_PILOT = False
CLOSED_FULL = False
FIXED_FULL = False


def configure(continuation, late2025=False, year2024=False, early=False, fill_samples=False, core_price=False,
              closed_pilot=False, closed_full=False, ratio_full=False, shared_full=False, ohlcv_full=False,
              fixed_full=False):
    global OUTPUT, MONTHS, SKIP_EXISTING_SOURCE_MONTH, FILL_SAMPLE_MONTHS, CHECK_EXISTING_STOCKS, SOURCES, CLOSED_PILOT, CLOSED_FULL
    global FIXED_FULL
    FIXED_FULL = fixed_full
    if continuation:
        OUTPUT = WORKSPACE / "runs" / "price8-next-202503-06"
        MONTHS = {"2025-03": "202502", "2025-04": "202503",
                  "2025-05": "202504", "2025-06": "202505"}
    if late2025:
        OUTPUT = WORKSPACE / "runs" / "price8-next-202507-12"
        MONTHS = {f"2025-{n:02d}": f"2025{n - 1:02d}" for n in range(7, 13)}
    if year2024:
        OUTPUT = WORKSPACE / "runs" / "price8-next-202401-12"
        MONTHS = {"2024-01": "202312", **{f"2024-{n:02d}": f"2024{n - 1:02d}" for n in range(2, 13)}}
        SKIP_EXISTING_SOURCE_MONTH = True
    if early:
        OUTPUT = WORKSPACE / "runs" / "price8-next-202101-2312"
        MONTHS = {f"{y}-{n:02d}": f"{y - 1}12" if n == 1 else f"{y}{n - 1:02d}"
                  for y in range(2021, 2024) for n in range(1, 13)}
        SKIP_EXISTING_SOURCE_MONTH = True
    if fill_samples:
        OUTPUT = WORKSPACE / "runs" / "price8-fill-202101-2412"
        MONTHS = {f"{y}-{n:02d}": f"{y - 1}12" if n == 1 else f"{y}{n - 1:02d}"
                  for y in range(2021, 2025) for n in range(1, 13)}
        FILL_SAMPLE_MONTHS = True
    if core_price:
        OUTPUT = WORKSPACE / "runs" / "price8-core-202101-2512"
        MONTHS = {f"{y}-{n:02d}": f"{y - 1}12" if n == 1 else f"{y}{n - 1:02d}"
                  for y in range(2021, 2026) for n in range(1, 13)}
        SOURCES = ["TALIB::SMA", "TALIB::BOP", "TALIB::MIDPRICE", "TALIB::TRANGE"]
        CHECK_EXISTING_STOCKS = True
    if closed_pilot or closed_full or ratio_full or shared_full or ohlcv_full or fixed_full:
        from quant_pilot.price_closed_forms import SOURCES as closed_sources
        SOURCES = list(closed_sources)
        CLOSED_PILOT = closed_pilot
        CLOSED_FULL = closed_full
        if closed_pilot:
            OUTPUT = WORKSPACE / "runs" / "price8-closed-pilot-202501"
            MONTHS = {"2025-01": "202412"}
        else:
            OUTPUT = WORKSPACE / "runs" / "price8-closed-202101-2512"
            MONTHS = {f"2025-{n:02d}": f"2025{n - 1:02d}" if n > 1 else "202412" for n in range(1, 13)}
            MONTHS.update({f"{y}-{n:02d}": f"{y - 1}12" if n == 1 else f"{y}{n - 1:02d}"
                           for y in range(2021, 2025) for n in range(1, 13)})
    if ratio_full:
        OUTPUT = WORKSPACE / "runs" / "price3-ratio-current-202101-2512"
        SOURCES = ["TALIB::ROCP", "TALIB::ROCR", "TALIB::ROCR100"]
        CHECK_EXISTING_STOCKS = True
    if shared_full:
        from quant_pilot.price_batch import SHARED_CLOSE_SOURCES
        OUTPUT = WORKSPACE / "runs" / "price12-shared-202101-2512"
        SOURCES = list(SHARED_CLOSE_SOURCES)
        CHECK_EXISTING_STOCKS = True
    if ohlcv_full:
        from quant_pilot.price_batch import OHLCV_FINITE_SOURCES
        OUTPUT = WORKSPACE / "runs" / "price15-ohlcv-202101-2512"
        SOURCES = list(OHLCV_FINITE_SOURCES)
        CHECK_EXISTING_STOCKS = True
    if fixed_full:
        OUTPUT = WORKSPACE / "runs" / "price3-fixed-seed-202101-2512"
        SOURCES = ["TALIB::EMA", "TALIB::RSI", "TALIB::ATR"]
        CHECK_EXISTING_STOCKS = True


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_write(path, obj):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
    temp.replace(path)


def build_jobs():
    ledger = json.loads((WORKSPACE / "handoff/real527-ledger.json").read_text())
    accepted = {(b["month"], source) for section in ("daily", "batches")
                for b in ledger[section].values() if b.get("decision") == "ACCEPTED"
                for source in b.get("sources", ())}
    jobs = []
    for month, base in MONTHS.items():
        sources = [s for s in SOURCES if (month, s) not in accepted]
        if FILL_SAMPLE_MONTHS:
            sources = [s for s in SOURCES if s not in sources]
        elif CHECK_EXISTING_STOCKS:
            sources = SOURCES
        elif not SKIP_EXISTING_SOURCE_MONTH and sources != SOURCES:
            raise ValueError(f"Existing sample overlaps {month}; exact-key reuse review is required")
        if not sources:
            continue
        if base == "202012":
            pool_receipt = WORKSPACE / "handoff/price8-initial-202012-pool.json"
            ids = sorted({int(s.split(":")[1]) for s in json.loads(pool_receipt.read_text())["security_ids"]})
        else:
            p = WORKSPACE / f"runs/pilot6-{base}-delayed-v1/raw_factors.csv"
            pool_receipt = p.with_name("receipt.json")
            with p.open(newline="") as f:
                ids = sorted({int(row["security_id"].split(":")[1]) for row in csv.DictReader(f)})
        assert len(ids) == 400
        if FILL_SAMPLE_MONTHS or CHECK_EXISTING_STOCKS:
            for section in ("daily", "batches"):
                for batch in ledger[section].values():
                    if (batch.get("decision") != "ACCEPTED" or batch.get("month") != month
                            or not set(batch.get("sources", ())).intersection(sources)):
                        continue
                    folder = WORKSPACE / "runs" / "real527" / batch["run_id"]
                    receipt = json.loads((folder / "receipt.json").read_text())
                    assert receipt["independently_verified"]
                    assert sha(folder / "raw.csv") == receipt["outputs"]["raw.csv"]
                    if set(ids).intersection(receipt["scope"]["ids"]):
                        raise ValueError(f"Existing accepted sample overlaps a target stock in {month}")
        if CLOSED_PILOT:
            for source in sources:
                jobs.append({"name": f"{month}-{source.split('::')[-1]}-part1", "month": month,
                             "sources": [source], "pool_receipt_sha256": sha(pool_receipt),
                             "pool_reference_month": base, "ids": ids[:100]})
            continue
        parts = [(n + 1, ids[n * 100:(n + 1) * 100]) for n in range(4)]
        if FIXED_FULL and month == "2021-01":
            pilot = OUTPUT.parent / "price3-fixed-seed-pilot-202101"
            first = json.loads((pilot / f"{month}-part1/job.json").read_text())
            assert first["name"] == f"{month}-part1" and first["month"] == month
            assert first["sources"] == sources and first["pool_receipt_sha256"] == sha(pool_receipt)
            assert first["pool_reference_month"] == base
            assert len(first["ids"]) == len(set(first["ids"])) == 8 and set(first["ids"]) <= set(ids)
            read_verified(first, pilot)
            jobs.append(first)
            remaining = sorted(set(ids) - set(first["ids"]))
            parts = [(n + 2, remaining[n * 100:(n + 1) * 100]) for n in range(4)]
        if CLOSED_FULL and month == "2025-01":
            pilot = OUTPUT.parent / "price8-closed-pilot-202501"
            for source in sources:
                folder = pilot / f"{month}-{source.split('::')[-1]}-part1"
                r = json.loads((folder / "receipt.json").read_text())
                job = json.loads((folder / "job.json").read_text())
                assert r["independently_verified"] and r["key_audit"]["eligible"]
                assert r["outputs"]["raw.csv"] == sha(folder / "raw.csv")
                assert job["ids"] == ids[:100] and job["sources"] == [source]
                assert job["pool_receipt_sha256"] == sha(pool_receipt)
            parts = parts[1:]
        for part, securities in parts:
            jobs.append({"name": f"{month}-part{part}", "month": month, "sources": sources,
                         "pool_receipt_sha256": sha(pool_receipt),
                         "pool_reference_month": base, "ids": securities})
    return jobs


def read_verified(job, root=None):
    folder = (root or OUTPUT) / job["name"]
    receipt = json.loads((folder / "receipt.json").read_text())
    assert json.loads((folder / "job.json").read_text()) == job
    assert receipt["independently_verified"] and receipt["key_audit"]["eligible"] and not receipt["gated"]
    assert sha(folder / "raw.csv") == receipt["outputs"]["raw.csv"]
    return {"name": job["name"], "keys": receipt["key_audit"]["unique_keys"],
            "finite": receipt["status_audit"]["finite"],
            "unavailable": receipt["status_audit"]["unavailable"],
            "worker_pid": receipt.get("worker_pid"),
            "started_at": receipt["started_at"], "completed_at": receipt["completed_at"],
            "raw_sha256": receipt["outputs"]["raw.csv"]}


def work(job):
    from quant_pilot import price_batch as b

    def no_qwen(*args, **kwargs):
        raise RuntimeError("Unexpected attempt to call local model")

    with TemporaryDirectory(dir=OUTPUT, prefix=".work-") as d:
        temp = Path(d)
        b.ACCEPTED, b.DIAGNOSTIC = temp / "accepted", temp / "diagnostic"
        b.LEDGER = temp / "local-ledger.json"
        b.qwen_gate = no_qwen
        receipt = b.run_daily_batch(job["sources"], job["month"], job["ids"], diagnostic=True)
        folder = b.DIAGNOSTIC / receipt["run_id"]
        assert receipt["key_audit"]["eligible"] and receipt["independently_verified"] and not receipt["gated"], {
            "audit": receipt["key_audit"], "checks": receipt["checks"], "exec_errors": receipt["exec_errors"]
        }
        assert sha(folder / "raw.csv") == receipt["outputs"]["raw.csv"]
        receipt["worker_pid"] = os.getpid()
        json_write(folder / "receipt.json", receipt)
        json_write(folder / "job.json", job)
        folder.rename(OUTPUT / job["name"])


def dispatch(task):
    job, path, batch_flag = task
    if (OUTPUT / job["name"]).exists():
        return {**read_verified(job), "reused": True}
    pressure = int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"]))
    if pressure > 1:
        return {"name": job["name"], "state": "WAIT_MEMORY_PRESSURE", "level": pressure}
    env = {**os.environ, **dict.fromkeys(("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
                                        "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS"), "1")}
    command = [sys.executable, "-B", __file__, "--worker", str(path)]
    if batch_flag:
        command.append(batch_flag)
    launched_at = datetime.now(timezone.utc).isoformat()
    result = subprocess.run(command, env=env, capture_output=True, text=True)
    exited_at = datetime.now(timezone.utc).isoformat()
    if result.returncode:
        error(log=OUTPUT / (job["name"] + ".error.txt"), result=result)
        return {"name": job["name"], "state": "FAILED", "returncode": result.returncode}
    return {**read_verified(job), "reused": False, "launched_at": launched_at, "exited_at": exited_at}


def error(log, result):
    log.write_text(result.stdout + "\n" + result.stderr)


def main(continuation=False, late2025=False, year2024=False, early=False, fill_samples=False, core_price=False,
         closed_pilot=False, closed_full=False, ratio_full=False, shared_full=False, ohlcv_full=False,
         fixed_full=False):
    configure(continuation, late2025, year2024, early, fill_samples, core_price, closed_pilot, closed_full,
              ratio_full, shared_full, ohlcv_full, fixed_full)
    batch_flag = next((flag for enabled, flag in (
        (fixed_full, "--fixed-full"),
        (ohlcv_full, "--ohlcv-full"), (shared_full, "--shared-full"), (ratio_full, "--ratio-full"),
        (closed_full, "--closed-full"), (closed_pilot, "--closed-pilot"),
        (core_price, "--core-price"), (fill_samples, "--fill-samples"),
        (early, "--early"), (year2024, "--year-2024"),
        (late2025, "--late-2025"), (continuation, "--continuation")
    ) if enabled), None)
    OUTPUT.mkdir(exist_ok=True)
    with (OUTPUT / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        jobs = build_jobs()
        pilots = []
        if shared_full or ohlcv_full:
            folder = "price15-ohlcv-pilot-202501" if ohlcv_full else "price12-shared-pilot-202501"
            pilots.append((OUTPUT.parent / folder, jobs[0]))
        if fixed_full:
            by_name = {job["name"]: job for job in jobs}
            pilots.extend((OUTPUT.parent / f"price3-fixed-seed-pilot-20210{month}",
                           by_name[f"2021-0{month}-part1"]) for month in (1, 2))
        for pilot, first in pilots:
            name = first["name"]
            if not (OUTPUT / name).exists():
                read_verified(first, pilot)
                with TemporaryDirectory(dir=OUTPUT, prefix=".reuse-") as scratch:
                    staged = Path(scratch) / name
                    shutil.copytree(pilot / name, staged)
                    read_verified(first, Path(scratch))
                    staged.rename(OUTPUT / name)
        before = {name: sha(WORKSPACE / "handoff" / name)
                  for name in ("real527-ledger.json", "pilot6-delayed.ledger.json")}
        with TemporaryDirectory(dir=OUTPUT, prefix=".queue-") as d:
            paths = [Path(d) / (j["name"] + ".json") for j in jobs]
            for job, path in zip(jobs, paths, strict=True):
                json_write(path, job)
            with ThreadPoolExecutor(max_workers=8) as pool:
                records = list(pool.map(dispatch, ((job, path, batch_flag)
                                                  for job, path in zip(jobs, paths, strict=True))))
        unchanged = all(sha(WORKSPACE / "handoff" / name) == value for name, value in before.items())
        result = {"max_workers": 8, "months": list(MONTHS), "jobs": records, "existing_ledgers_unchanged": unchanged,
                  "totals": {key: sum(r.get(key, 0) for r in records) for key in ("keys", "finite", "unavailable")},
                  "verified_shards": sum("keys" in r for r in records)}
        json_write(OUTPUT / "summary.json", result)
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return int(result["verified_shards"] != len(jobs) or not unchanged)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    batches = parser.add_mutually_exclusive_group()
    batches.add_argument("--continuation", action="store_true")
    batches.add_argument("--late-2025", action="store_true")
    batches.add_argument("--year-2024", action="store_true")
    batches.add_argument("--early", action="store_true")
    batches.add_argument("--fill-samples", action="store_true")
    batches.add_argument("--core-price", action="store_true")
    batches.add_argument("--closed-pilot", action="store_true")
    batches.add_argument("--closed-full", action="store_true")
    batches.add_argument("--ratio-full", action="store_true")
    batches.add_argument("--shared-full", action="store_true")
    batches.add_argument("--ohlcv-full", action="store_true")
    batches.add_argument("--fixed-full", action="store_true")
    parser.add_argument("--worker", type=Path)
    args = parser.parse_args()
    if args.worker:
        configure(args.continuation, args.late_2025, args.year_2024, args.early, args.fill_samples,
                  args.core_price, args.closed_pilot, args.closed_full, args.ratio_full, args.shared_full,
                  args.ohlcv_full, args.fixed_full)
        work(json.loads(args.worker.read_text()))
    else:
        raise SystemExit(main(args.continuation, args.late_2025, args.year_2024, args.early,
                              args.fill_samples, args.core_price, args.closed_pilot, args.closed_full, args.ratio_full,
                              args.shared_full, args.ohlcv_full, args.fixed_full))
