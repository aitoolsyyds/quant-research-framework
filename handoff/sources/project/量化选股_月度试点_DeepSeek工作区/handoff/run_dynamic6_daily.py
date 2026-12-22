"""Dispatch the first dynamic group and read back every committed key."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
import fcntl
import gzip
import json
import math
from pathlib import Path
import subprocess
import sys

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster
from candle_full_dispatch import atomic_json
from dynamic6_daily_cohort import CLOSEOUT, DAILY_SCOPE, IDS, read
from quant_pilot import pilot_inputs
from run_price6_corrections import ENV


WORKER = Path(__file__).with_name("dynamic6_daily_cohort.py")


def checked_shard(month, offset, count, plan, clocks):
    name = f"dynamic6-window-{month}-offset{offset}-n{count}"
    folder = ROOT / "runs" / name
    if not folder.is_dir():
        with (ROOT / "runs" / f"{name}.log").open("a", encoding="utf-8") as log:
            subprocess.run([sys.executable, "-B", str(WORKER), month, "--offset", str(offset), "--count", str(count)],
                           cwd=ROOT, env=ENV, stdout=log, stderr=subprocess.STDOUT, check=True)
    path = folder / "receipt.json"
    receipt = read(path)
    raw = folder / "raw.jsonl.gz"
    assert receipt["raw_sha256"] == hash_file(raw) and receipt["daily_scope_sha256"] == hash_file(DAILY_SCOPE)
    assert receipt["day_section_closeout_sha256"] == hash_file(CLOSEOUT)
    assert receipt["offset"] == offset and receipt["securities"] == count and receipt["period"] == month
    table = plan["months"][month]
    roster, roster_hash, _, _ = daily_price_roster(month)
    assert roster_hash == receipt["roster_sha256"] == table["roster_sha256"]
    native_ids = {f"SHARADAR:{n}" for n in roster[offset:offset+count]}
    valid_days = {d.isoformat(): t.isoformat() for d, t in clocks.items()
                  if table["first_session"] <= d.isoformat() <= table["last_session"]}
    assert len(valid_days) == table["sessions"]
    states, keys = Counter(), set()
    with gzip.open(raw, "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            security, day, sid = (row[k] for k in ("security_id", "period_id", "source_id"))
            key = security, day, sid
            assert security in native_ids and sid in {f"FORMULAIC101:{s}" for s in IDS} and row["component_id"] == "raw"
            assert row["signal_available_at"] == valid_days[day]
            assert row["latest_input_available_at"] <= row["signal_available_at"]
            assert key not in keys
            keys.add(key)
            state = row["state"]
            assert state in {"FINITE", "SOURCE_NULL_OR_UNDEFINED", "HELD_INDEPENDENT_DISAGREEMENT"}
            assert math.isfinite(row["raw"]) if state == "FINITE" else row["raw"] is None
            states[state] += 1
    assert len(keys) == states.total() == receipt["keys"] == count * len(valid_days) * len(IDS)
    assert states == receipt["states"]
    return name, hash_file(path), states


def main():
    assert read(CLOSEOUT)["arithmetic_or_source_rows_all_accounted"] is True
    plan = read(DAILY_SCOPE)
    cal = pilot_inputs.calendar()
    clocks = pilot_inputs.delivery_index(sorted(cal), cal)
    example = checked_shard("202501", 0, 8, plan, clocks)
    assert example[2]["FINITE"] > 0 and not example[2]["HELD_INDEPENDENT_DISAGREEMENT"]
    jobs = []
    for month in sorted(plan["months"], reverse=True):
        jobs.extend((month, offset, 100) for offset in (100, 200, 300))
        jobs.append((month, 8, 92) if month == "202501" else (month, 0, 100))
    target = 502000 * len(IDS)
    complete, failures, totals = {example[0]: example[1]}, {}, example[2].copy()
    with (ROOT / "runs/.dynamic6-dispatch.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with ThreadPoolExecutor(max_workers=6) as pool:
            handles = {pool.submit(checked_shard, *job, plan, clocks): job for job in jobs}
            for future in as_completed(handles):
                try:
                    name, digest, counts = future.result()
                    complete[name] = digest
                    totals.update(counts)
                except (AssertionError, KeyError, OSError, ValueError, subprocess.CalledProcessError) as exc:
                    failures["-".join(map(str, handles[future]))] = f"{type(exc).__name__}: {exc}"
                atomic_json(ROOT / "runs/dynamic6-daily-progress.json",
                            {"expected_shards": len(jobs) + 1, "target_keys": target,
                             "states": totals, "completed": complete, "failures": failures,
                             "daily_closeout_sha256": hash_file(CLOSEOUT)})
    print({"completed_shards": len(complete), "target": target, "states": totals, "failed_shards": len(failures)})
    return int(bool(failures) or totals.total() != target)


if __name__ == "__main__":
    raise SystemExit(main())
