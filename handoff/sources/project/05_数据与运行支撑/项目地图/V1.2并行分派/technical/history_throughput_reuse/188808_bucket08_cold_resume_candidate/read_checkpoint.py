"""Audit the exact paused 188808/2010 checkpoint using the original reader."""
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
TECHNICAL = HERE.parents[1]
sys.path.insert(0, str(TECHNICAL / "next_legacy_reuse_after_198060_candidate"))
from preflight import GOAL, digest, migration, module, need, pin, read, stat_only

BRIDGE = GOAL / "technical_bucket08_scope_binding_v1"
OWNER = BRIDGE / "scopes/bucket_08/2010"
NATIVE = 188808
OUTPUT = OWNER / "runs" / str(NATIVE)
PRODUCT = OUTPUT / str(NATIVE)
MIGRATED_GROUP = "A_复合时序与Hilbert组件_v5"
PIDS = (89816, 19293, 52306, 89071, 24041, 60698)


def guard(permitted_parquet):
    def audit(event, args):
        if event.startswith("socket.") or event in ("fcntl.lockf", "fcntl.flock"):
            raise PermissionError("OFFLINE_NO_PRODUCTION_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(not args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC),
                 f"READ_ONLY_CHECKPOINT:{path}")
            need(path.suffix not in (".npz", ".npy", ".csv", ".gz", ".lock") and "parts" not in path.parts
                 and (path.suffix != ".parquet" or path in permitted_parquet), f"CHECKPOINT_ONLY:{path}")
        if event in ("os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.link", "os.symlink"):
            raise PermissionError("READ_ONLY_CHECKPOINT")
    sys.addaudithook(audit)


def inspect():
    sys.path.insert(0, str(BRIDGE))
    generic = module(BRIDGE / "generic.py", "_original_bucket08_generic")
    adapter = generic.bound("adapter", OWNER)
    annual, entry, book_type, _, request, _, oracle, targets = adapter.basis(NATIVE)
    scope_doc = read(OWNER / "SCOPE_READY.json")
    days = targets[NATIVE]
    catalogue_path = GOAL / "technical_full_history_scope_v1/2010.json"
    frozen, = (r for r in read(catalogue_path)["jobs"] if r["native"] == NATIVE)
    need(len(days) == len(set(days)) == 252 and digest(days) == frozen["observation_dates_sha256"]
         and frozen["component_keys"] == 79632 and scope_doc["bucket"] == NATIVE % 64 == 8,
         "ORIGINAL_SCOPE_AWAY_FROM_FROZEN_CENSUS")
    binding = read(OUTPUT / "SCOPE.json")
    need(binding == {"format": "NATIVE_SHARED_COMPACT_V1", "mode": "prepared_real", "scope": [NATIVE],
                     "chunk_days": 4, "schedule": request["target_sha256"], "input": request["input_manifest_sha256"]},
         "CHECKPOINT_SOURCE_SCOPE_CHANGED")
    refs, stored, phases, run_logs = [], [], [], {}
    offsets = list(range(248, -1, -4))
    done, missing = offsets[:60], offsets[60:]
    need(set(PRODUCT.glob("block_*")) == {PRODUCT / f"block_{off:03}" for off in done}
         and not (OUTPUT / "READY.json").exists() and not (PRODUCT / "READY.json").exists()
         and not (OWNER / f"CHECK_{NATIVE}.json").exists(), "ORIGINAL_PARTIAL_CHECKPOINT_ADVANCED")
    for num, pid in enumerate(PIDS, 1):
        name = f"{NATIVE}_segment{num:03}"
        run = OWNER / "native" / name
        launch, wait = run / "compute.launch.json", run / "compute.exit.json"
        start, end = read(launch), read(wait)
        result = OWNER / "segments" / f"{name}.json"
        need(start["pid"] == end["pid"] == pid and start["identity"] == end["identity"]
             and start["argv"][-3:] == [str(OWNER / "recover.py"), "compute", name]
             and end["source"] == "OWN_SUBPROCESS_WAIT" and end["native_exit"] == int(num == len(PIDS))
             and result.exists() is (num < len(PIDS)), "OLD_PRODUCER_TERMINAL_CHANGED")
        phases.append({"launch": pin(launch), "wait": pin(wait), "exit": end["native_exit"],
                       "report_or_error": pin(result if result.exists() else run / "compute.log")})
    for log in OUTPUT.glob("RUN_*.jsonl"):
        messages = [json.loads(line) for line in log.read_bytes().splitlines()]
        top = messages[0]
        pid = top["pid"]
        index = PIDS.index(pid)
        need(pid not in run_logs and top["event"] == "START" and top["binding"] == binding
             and [r["offset"] for r in messages if r["event"] == "BLOCK_COMMITTED"] == done[index * 12:(index + 1) * 12]
             and [r["member"] for r in messages if r["event"] == "BEFORE_OPEN"] == (request["parts"] if index == 0 else []),
             "OLD_CHECKPOINT_ORDER_OR_MARKET_SOURCE_DRIFT")
        run_logs[pid] = pin(log)
    need(set(run_logs) == set(PIDS), "ORIGINAL_OWNER_LOGS_INCOMPLETE")
    window_ref = None
    for off in done:
        folder = PRODUCT / f"block_{off:03}"
        ref = folder / "COMMIT.json"
        commit = read(ref)
        refs.append(pin(ref))
        need(commit["binding"] == binding and commit["native"] == NATIVE and commit["dates"] == days[off:off + 4]
             and commit["keys"] == len(commit["dates"]) * 316 and len(commit["tables"]) == 7,
             "ORIGINAL_COMMITTED_SPAN_DRIFT")
        window_ref = window_ref or commit["window"]
        need(window_ref == commit["window"] and Path(window_ref["path"]) == PRODUCT / "coordinate_window.parquet",
             "CHECKPOINT_C140_WINDOW_DRIFT")
        for table in commit["tables"].values():
            path = Path(table["path"])
            need(path.parent == folder and path.resolve() == path, "COMMIT_TABLE_WRONG_OWNER")
            stored.append(stat_only(path, table["bytes"]))
    stored.append(stat_only(Path(window_ref["path"]), window_ref["bytes"]))
    frame = PRODUCT / "source_frame"
    frame_ref, boundary = read(frame / "window_manifest.json"), read(frame / "BOUNDARY.json")["boundary"]
    need(frame_ref["binding"] == binding | {"native": NATIVE, "end": days[-1]}
         and boundary["native_id"] == NATIVE and boundary["coverage_start"] == "1997-12-31"
         and boundary["coverage_end"] == days[-1] and boundary["qualification_target_sha256"] == request["target_sha256"],
         "FROZEN_REUSE_SOURCE_FRAME_DRIFT")
    original_samples = [r for r in oracle["expected_rows"] + oracle["stc_expected_rows"]
                        if r["key"][1] == f"SHARADAR:{NATIVE}" and r["key"][0] in days]
    report = {
        "status": "ORIGINAL_2010_188808_C140_COMMITTED_PREFIX_VERIFIED",
        "at_utc": datetime.now(timezone.utc).isoformat(), "task": request["task_id"], "original_output": str(OUTPUT),
        "frozen_catalogue": pin(catalogue_path), "frozen_days": days, "frozen_keys": frozen["component_keys"],
        "a_original_phases": phases, "old_run_logs": list(run_logs.values()), "commits": refs,
        "binding": binding, "window": window_ref, "source_frame": [pin(frame / "BOUNDARY.json"), pin(frame / "window_manifest.json")],
        "source_frame_identity": stat_only(frame / "window.parquet", frame_ref["parquet"]["bytes"]),
        "future_check_samples": len(original_samples), "missing_offsets": missing, "missing_keys": 316 * 4 * len(missing),
        "former_operator_error_now_resolves": migration(MIGRATED_GROUP, Path(phases[-1]["report_or_error"]["path"])),
        "formal_key_credit": 0, "market_or_prepared_body_reads": 0, "production_lease_opened": False,
    }
    from importlib.util import module_from_spec, spec_from_file_location
    import compact
    codec_spec = spec_from_file_location("_scope188808_original_codec", Path(request["code"]["codec"]["path"]))
    codec = module_from_spec(codec_spec)
    codec_spec.loader.exec_module(codec)
    need(pin(Path(codec.__file__)) == request["code"]["codec"], "ORIGINAL_C140_CODE_DRIFT")
    book, seen, states = book_type(codec), set(), Counter()
    guard({Path(r["path"]) for r in stored})
    window = codec.Window(codec.table_from_pin(window_ref, "window", 16 << 20))
    for ref in refs:
        path = Path(ref["path"])
        need(pin(path) == ref, "ORIGINAL_COMMIT_DRIFT")
        keys, counts = compact.read_committed(codec, read(path), path.parent, book, window, absorb=True)
        need(not seen.intersection(keys), "DUPLICATE_OLD_CHECKPOINT_KEY")
        seen.update(keys)
        states.update(counts)
    need(len(seen) == sum(states.values()) == 75840
         and all(stat_only(Path(r["path"]), r["bytes"]) == r for r in stored), "OLD_C140_PREFIX_EXTENT_OR_IDENTITY_DRIFT")
    return report | {"independently_reopened_keys": len(seen), "original_C140_blocks": len(refs), "states": dict(states)}


if __name__ == "__main__":
    print(json.dumps(inspect(), ensure_ascii=False, indent=2))
