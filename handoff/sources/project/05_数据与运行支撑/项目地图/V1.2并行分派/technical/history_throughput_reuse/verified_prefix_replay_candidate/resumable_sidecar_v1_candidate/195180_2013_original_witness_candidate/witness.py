"""Read the exact 59 committed 195180/2013 blocks through the original C140 reader."""
import csv
from datetime import datetime, timedelta
import gzip
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
import sys
from time import perf_counter, process_time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import sidecar as S

PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
TECH = HERE.parents[3]
LEGACY = TECH / "next_legacy_reuse_after_198060_candidate"
PLAN = LEGACY / "PREFLIGHT_2013_195180.json"
PLAN_SHA = "753b08a3d8ee5e50eddf774712c97afff5c0eab4e55a7d926a88ee79bc9168a1"
OLD = LEGACY / "future.py"
OLD_SHA = "50a2c19d8dc925bef6007b3484fd14f02dc302f0493b2724b2947d5991aaac8a"
PREFLIGHT_SHA = "b0a768817b8f0b3ecbc485a07c15e4ebbf6fa72955574f0d69c8238755ee6dfe"
SIDECAR_SHA = "fa9c3285dcb6f607256e4d8add4baa033738912fb4a6ee2e45a2285563cee3da"
NATIVE, YEAR = 195180, "2013"
RSS_CAP = 1 << 30


def save(path, value):
    with path.open("xb") as out:
        out.write(S._R.wire(value))
        out.flush()
        os.fsync(out.fileno())
    return S.pin(path)


def peak_rss():
    return getrusage(RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def module(path, name, checksum):
    S.sealed_source(path, checksum)
    spec = spec_from_file_location(name, path)
    out = module_from_spec(spec)
    spec.loader.exec_module(out)
    return out


def original_worker():
    saved = sys.modules.get("preflight")
    sys.modules["preflight"] = module(LEGACY / "preflight.py", "_frozen_195180_preflight", PREFLIGHT_SHA)
    try:
        return module(OLD, "_frozen_195180_code", OLD_SHA)
    finally:
        if saved is None:
            sys.modules.pop("preflight", None)
        else:
            sys.modules["preflight"] = saved


class ReadOnly:
    body_suffixes = {".gz", ".zip", ".zst", ".csv", ".npz", ".npy", ".parquet", ".arrow", ".sqlite", ".db", ".lock"}
    writes = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND

    def __init__(self, run, data):
        self.run = run
        self.data = data
        self.opened = {}

    def audit(self, event, args):
        S.need(event != "fcntl.flock" and not event.startswith("socket.") and event != "subprocess.Popen",
               "WITNESS_NO_LOCK_NETWORK_OR_CHILD")
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink", "os.chmod"}:
            for arg in args[:2 if event in {"os.rename", "os.link", "os.symlink"} else 1]:
                S.need(Path(os.fsdecode(arg)).resolve().is_relative_to(self.run), "WITNESS_MUTATION_OUTSIDE_OWNER")
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & self.writes:
            S.need(path.is_relative_to(self.run), "WITNESS_WRITE_OUTSIDE_OWNER:" + str(path))
        if path.is_relative_to(PROJECT) and path.suffix in self.body_suffixes:
            S.need(path in self.data, "UNAUTHORIZED_MARKET_FRAME_OR_LOCK_BODY:" + str(path))
            self.opened[str(path)] = self.opened.get(str(path), 0) + 1


def read_calendar(ref, days, appointments):
    raw = S._R.content(Path(ref["path"]), ref, 2 << 20)
    rows = list(csv.DictReader(gzip.decompress(raw).decode("utf-8-sig").splitlines()))
    clocks = {day["session_date"]: datetime.fromisoformat(next_day["close"]) for day, next_day in zip(rows, rows[1:])}
    S.need(all(d in clocks and d in appointments for d in days), "ORIGINAL_CALENDAR_BOUND_TO_ALL_252_DAYS")
    for day in days:
        a = appointments[day]
        observed = datetime.fromisoformat(a["quote_ready_at"])
        S.need(observed == clocks[day] == datetime.fromisoformat(a["qualification_asof_at"])
               and datetime.fromisoformat(a["score_at"]) == observed + timedelta(seconds=1), "ORIGINAL_CALENDAR_CLOCK_DRIFT")
    return {"ref": ref, "mapped_frozen_sessions": len(days), "first": days[0], "last": days[-1]}


def main():
    S.need(sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv) == 2, "EXACT_ISOLATED_WITNESS_INVOCATION")
    output = Path(sys.argv[1]).resolve()
    S.need(output.parent == HERE and output.name.startswith("run-") and output.is_dir() and os.nice(0) >= 15,
           "EXACT_PRIVATE_WITNESS_EVIDENCE_ROOT")
    S.need(S.pin(Path(S.__file__))["sha256"] == SIDECAR_SHA, "SEALED_SIDECAR_SOURCE_DRIFT")
    plan_ref = S.pin(PLAN)
    S.need(plan_ref["sha256"] == PLAN_SHA, "EXACT_FROZEN_195180_PLAN")
    plan = S.load(plan_ref)
    owner = Path(plan["old_output"]) / str(NATIVE)
    refs = plan["old_commit_metadata"]
    commits = [S.load(ref) for ref in refs]
    days = plan["frozen_days"]
    S.need(plan["scope"] == "tech265.44.2013.195180" and plan["year"] == YEAR and plan["native"] == NATIVE
           and plan["old_offsets"] == list(range(248, 12, -4)) and plan["missing_offsets"] == [12, 8, 4, 0]
           and len(days) == 252 and len(commits) == 59 and plan["old_keys"] == 74576,
           "EXACT_59_EXISTING_AND_FOUR_MISSING")
    allowed = {Path(plan["calendar_metadata"]["path"]), owner / "coordinate_window.parquet"}
    for offset, commit, ref in zip(plan["old_offsets"], commits, refs, strict=True):
        prefix = owner / f"block_{offset:03}"
        S.need(Path(ref["path"]) == prefix / "COMMIT.json" and commit["dates"] == days[offset:offset + 4]
               and commit["binding"] == plan["retained_binding"] and commit["native"] == NATIVE,
               "ORIGINAL_FROZEN_PREFIX_ORDER_OR_GRID_DRIFT")
        for kind, pinned in commit["tables"].items():
            path = prefix / (kind + ".parquet")
            S.need(Path(pinned["path"]) == path, "EXACT_ORIGINAL_C140_MEMBER_OWNER")
            allowed.add(path)
    S.need(len(allowed) == 415, "EXACT_413_OUTPUT_TABLES_PLUS_WINDOW_AND_CALENDAR")
    audit = ReadOnly(output, allowed)
    sys.addaudithook(audit.audit)
    old = original_worker()
    release_ref, old_plan = old.plan_for(YEAR)
    S.need(release_ref == plan_ref and old_plan == plan, "SAME_ORIGINAL_COLD_RESTART_PLAN")
    old.check_state(plan, complete=False)
    adapter_ref, = [ref for ref in plan["a_b_source"]["adapter_and_control"] if Path(ref["path"]).name == "adapter.py"]
    adapter = module(Path(adapter_ref["path"]), "_original_195180_exact_production_adapter", adapter_ref["sha256"])
    annual, entry, book, base, req, spec, oracle, targets = adapter.basis(NATIVE)
    S.need(targets == {NATIVE: days} and req["task_id"] == plan["scope"] and req["calendar"] == plan["calendar_metadata"]
           and req["native_index"] == plan["native_index"] and req["input_complete"] == plan["input_complete"]
           and req["parts"] == plan["prepared_parts_prohibited"] and req["input_manifest_sha256"] == plan["retained_binding"]["input"]
           and req["target_sha256"] == plan["retained_binding"]["schedule"] and req["components"] == 316,
           "AUTHORISED_ORIGINAL_195180_REQUEST_DRIFT")
    clock = read_calendar(req["calendar"], days, spec["appointments"])
    cat = S.load(req["component_catalog"])
    catalog = frozenset((record["source_id"], comp) for record in cat["sources"] for comp in record["components"])
    codec_ref = req["code"]["codec"]
    codec = module(Path(codec_ref["path"]), "_original_195180_c140_codec", codec_ref["sha256"])
    scope = S.Scope(owner, NATIVE, YEAR, 1, req["production_profile"], plan["retained_binding"], commits[0]["window"], catalog)
    S.need(S.pin(Path(annual.__file__)) == plan["a_b_source"]["annual"] and S.pin(Path(entry.__file__)) == plan["a_b_source"]["entry"],
           "PINNED_ORIGINAL_ANNUAL_AND_B_ENTRY")
    reader = annual.read_committed
    S.sealed_source(Path(reader.__code__.co_filename), S.COMPACT_SHA)
    progress = output / "ORIGINAL_READ_PROGRESS.jsonl"
    count = 0
    t0, cpu0 = perf_counter(), process_time()

    def observe(codec, commit, folder, active_book, window, *, absorb, visit=None):
        nonlocal count
        w0 = perf_counter()
        keys, states = reader(codec, commit, folder, active_book, window, absorb=absorb, visit=visit)
        count += 1
        S.need(peak_rss() <= RSS_CAP, "WITNESS_RSS_CAP")
        with progress.open("ab") as stream:
            stream.write(S._R.wire({"done": count, "offset": int(folder.name.removeprefix("block_")), "keys": len(keys),
                                    "canonical": commit["canonical"], "wall_s": perf_counter() - w0,
                                    "peak_rss_bytes": peak_rss()}) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        return keys, states

    witnessed = S.collect_original_witness(scope, refs, codec, book, observe)
    S.need(count == 59 and sum(witnessed["original_prefix_states"].values()) == 74576, "COMPLETE_59_ORIGINAL_READBACK")
    old.check_state(plan, complete=False)
    S.need(set(audit.opened) == {str(a) for a in allowed}, "EXACT_AUTHORIZED_OUTPUT_AND_CLOCK_BODY_SET")
    scope_record = save(output / "SCOPE_READBACK.json", {"status": "EXACT_195180_2013_ORIGINAL_OWNER_INPUT_AND_CLOCK",
                        "project": str(PROJECT), "scope": scope.document(), "native_resume_plan": plan_ref,
                        "calendar": clock, "input_complete": req["input_complete"], "native_index": req["native_index"],
                        "original_annual": plan["a_b_source"]["annual"], "original_B_entry": plan["a_b_source"]["entry"],
                        "component_catalog": req["component_catalog"], "verified_old_offsets": plan["old_offsets"],
                        "old_actual_A_exit_codes": [r["exit"] for r in plan["old_actual_a"]],
                        "missing_offsets": [12, 8, 4, 0], "missing_keys": 5056, "old_keys": 74576, "no_market_or_prepared_body_opens": True,
                        "no_frozen_source_frame_body_opens": True, "body_count_by_path": audit.opened,
                        "wall_s": perf_counter() - t0, "cpu_s": process_time() - cpu0, "peak_rss_bytes": peak_rss(), "formal_credit": 0})
    ref = save(output / "ORIGINAL_WITNESS.json", witnessed)
    print(json.dumps({"status": "PASS_ORIGINAL_C140_PREFIX_FULL_READBACK", "attestation": ref, "pid": os.getpid(),
                      "scope_check": scope_record, "progress": S.pin(progress), "old_commit_count": 59, "old_keys": 74576,
                      "missing_offsets": [12, 8, 4, 0], "production_lock_opened": False, "factor_calls": 0, "formal_credit": 0},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
