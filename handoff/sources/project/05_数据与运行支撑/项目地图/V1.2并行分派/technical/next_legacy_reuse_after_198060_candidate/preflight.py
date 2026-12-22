"""Read only verified metadata and source code for the two retained PRICE265 checkpoints."""
import argparse
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
OWNERS = GOAL / "technical_bucket44_remaining_years_v1"
B28 = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_递归77共享上下文_v28"
PINNED_REGISTRY = "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7"
LANES = {
    "2012": (195372, 250, 61, [16080, 52531, 90880, 37783, 92013, 46108], "A_OHLCV与递归组件_v3"),
    "2013": (195180, 252, 59, [24949, 84398, 44681, 8137, 89314], "A_多字段48技术组件_v7"),
}
CONTROLS = ("SCOPE_READY.json", "TARGETS.json", "QUEUE.json", "EXPECTED_READY.json",
            "PRESPECIFIED_READY.json", "PRODUCTION_RELEASE.json", "adapter.py", "recover.py")


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def digest(data):
    return sha256(json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                             allow_nan=False).encode()).hexdigest()


def exact(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}, raw


def pin(path):
    return exact(path)[0]


def read(path):
    return json.loads(path.read_bytes())


def stat_only(path, size):
    st = path.stat()
    need(not path.is_symlink() and path.is_file() and st.st_size == size, "OWNED_BODY_METADATA_DRIFT:" + str(path))
    return {"path": str(path), "bytes": st.st_size, "device": st.st_dev, "inode": st.st_ino}


def protected_reads():
    def audit(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0]))
            need(not (path.name.endswith((".parquet", ".npz", ".npy", ".csv", ".csv.gz", ".lock"))
                      or "parts" in path.parts), "METADATA_ONLY_NO_BODY_OR_LOCK:" + str(path))
            flags = args[2]
            need(not flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
                 "READ_ONLY_PREFLIGHT:" + str(path))
        if event in ("os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.link", "os.symlink", "os.chmod"):
            raise ValueError("READ_ONLY_PREFLIGHT:" + event)
    sys.addaudithook(audit)


def module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    obj = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(obj)
    return obj


def migration(group, old_error):
    registry = read(B28 / "bindings.json")
    refs = pin(B28 / "bindings.json")
    need(refs["sha256"] == PINNED_REGISTRY, "PINNED_B28_REGISTRY_DRIFT")
    operator = registry["groups"][group]["operator"]
    canonical = Path(operator["path"])
    alias = PROJECT / "02_因子研究与量化选股"
    legacy = alias / canonical.relative_to(FACTOR)
    need(alias.is_symlink() and alias.resolve() == FACTOR and legacy.samefile(canonical)
         and operator in registry["public_code_pins"] and pin(canonical) == operator,
         "SAME_FILE_AND_ORIGINAL_OPERATOR_SHA_REQUIRED")
    need(("UNPINNED_PURE_CODE:" + str(legacy)).encode() in old_error.read_bytes(),
         "ORIGINAL_FAILURE_MUST_BE_THE_SAME_LEGACY_OPERATOR")
    source = B28 / "component.py"
    b28 = module(source, "_read_only_b28")
    with b28.isolated():
        runtime = b28.Runtime(b28.data())
        need(runtime.module("native", legacy) is runtime.module("native", canonical),
             "ORIGINAL_B28_MUST_RESOLVE_TO_ONE_MODULE")
        try:
            runtime.module("native", canonical.with_name("not_a_frozen_operator.py"))
        except ValueError as error:
            need(str(error).startswith("UNPINNED_PURE_CODE:"), "ORIGINAL_RUNTIME_REJECTION_CHANGED")
        else:
            raise ValueError("UNFROZEN_OPERATOR_ADMITTED")
    return {"registry": refs, "source": pin(source), "operator": operator, "old": str(legacy),
            "same_device_inode": [canonical.stat().st_dev, canonical.stat().st_ino],
            "resolved_same_python_module": True, "unfrozen_operator_rejected": True}


def collect(year):
    native, n_days, kept, pids, group = LANES[year]
    owner = OWNERS / year
    out = owner / "runs" / str(native)
    product = out / str(native)
    controls = [pin(owner / name) for name in CONTROLS]
    scope = read(owner / "SCOPE_READY.json")
    calendar = read(owner / "TARGETS.json")["targets"][str(native)]
    catalogue_path = GOAL / "technical_full_history_scope_v1" / f"{year}.json"
    record, = (r for r in read(catalogue_path)["jobs"] if r["native"] == native)
    queue, = (r for r in read(owner / "QUEUE.json")["jobs"] if r["native"] == native)
    need(len(calendar) == len(set(calendar)) == n_days and calendar == sorted(calendar)
         and record["observation_dates_sha256"] == digest(calendar)
         and queue == {"native": native, "dates": n_days, "keys": n_days * 316}
         and record["component_keys"] == n_days * 316
         and scope["component_keys"] > n_days * 316 and scope["full_scope_unchanged"],
         "ORIGINAL_FROZEN_YEAR_PROJECTION_DRIFT")
    adapter = module(owner / "adapter.py", "_original_year_adapter")
    _, entry, _, _, request, _, oracle, targets = adapter.basis(native)
    need(targets == {native: calendar} and request["target_sha256"] == digest({str(native): calendar})
         and request["parts"] == scope["parts"] and request["native_index"] == scope["native_index"]
         and request["input_complete"] in scope["input_controls"] and request["calendar"] == scope["calendar"]
         and [request[k] for k in ("sources", "components", "chunk_days", "threads", "rss_cap", "output_cap", "disk_reserve")]
             == [265, 316, 4, 2, 1 << 30, 256 << 20, 8 << 30],
         "ORIGINAL_RUNTIME_LIMITS_OR_DATA_BINDING_DRIFT")
    samples = [r for r in oracle["expected_rows"] + oracle["stc_expected_rows"]
               if r["key"][1] == f"SHARADAR:{native}" and r["key"][0] in calendar]
    need(not samples, "ORIGINAL_FROZEN_B_NUMERIC_SET_NOT_EMPTY")
    all_offsets = list(range(4 * ((n_days - 1) // 4), -1, -4))
    offsets = all_offsets[:kept]
    need(set(product.glob("block_*")) == {product / f"block_{offset:03}" for offset in offsets}
         and not list(product.glob(".*pending*")) and not (out / "READY.json").exists()
         and not (product / "READY.json").exists() and not (owner / f"CHECK_{native}.json").exists(),
         "ALREADY_COMPLETE_OR_WRONG_COMMITTED_PREFIX")
    old = []
    for number, pid in enumerate(pids, 1):
        name = f"{native}_segment{number:03}"
        run = owner / "native" / name
        launch, wait = run / "compute.launch.json", run / "compute.exit.json"
        a, w = read(launch), read(wait)
        failed = number == len(pids)
        result = owner / "segments" / f"{name}.json"
        need(a["pid"] == w["pid"] == pid and a["identity"] == w["identity"]
             and a["argv"][-3:] == [str(owner / "recover.py"), "compute", name]
             and a["rss_cap"] == 1 << 30 and w["source"] == "OWN_SUBPROCESS_WAIT"
             and w["native_exit"] == int(failed) and result.is_file() != failed
             and not (run / "check.exit.json").exists(), "OLD_ACTUAL_A_OR_B_DRIFT")
        old.append({"pid": pid, "exit": w["native_exit"], "launch": pin(launch), "wait": pin(wait),
                    **({"error": pin(run / "compute.log")} if failed else {"result": pin(result)})})
    binding = {"format": "NATIVE_SHARED_COMPACT_V1", "mode": "prepared_real", "scope": [native],
               "chunk_days": 4, "schedule": request["target_sha256"]}
    frame = product / "source_frame"
    frame_manifest = read(frame / "window_manifest.json")
    first_commit = read(product / f"block_{offsets[0]:03}/COMMIT.json")
    binding["input"] = request["input_manifest_sha256"]
    need(read(out / "SCOPE.json") == binding, "ORIGINAL_OWNER_SCOPE_DRIFT")
    need(frame_manifest["binding"] == (binding | {"native": native, "end": calendar[-1]})
         and [r["native"] for r in frame_manifest["natives"]] == [native],
         "RETAINED_FRAME_NOT_THE_ORIGINAL_NATIVE")
    boundary = read(frame / "BOUNDARY.json")["boundary"]
    need((boundary["native_id"], boundary["namespace"], boundary["origin"], boundary["coverage_start"],
          boundary["coverage_end"], boundary["qualification_target_sha256"], boundary["input_complete_sha256"],
          boundary["native_index_sha256"]) == (native, 1, "REAL", "1997-12-31", calendar[-1], request["target_sha256"],
                                              request["input_complete"]["sha256"], request["native_index"]["sha256"]),
         "D74_ORIGINAL_FULL_WINDOW_OR_SOURCE_DRIFT")
    bodies = [stat_only(frame / "window.parquet", frame_manifest["parquet"]["bytes"]),
              stat_only(product / "coordinate_window.parquet", first_commit["window"]["bytes"])]
    need(first_commit["window"]["path"] == bodies[-1]["path"], "COORDINATE_WINDOW_NOT_OWNED")
    commit_refs, old_keys = [], 0
    for off in offsets:
        folder = product / f"block_{off:03}"
        path = folder / "COMMIT.json"
        commit = read(path)
        expected_days = calendar[off:off + 4]
        need(commit["binding"] == binding and commit["native"] == native and commit["dates"] == expected_days
             and commit["keys"] == len(expected_days) * 316 and commit["window"] == first_commit["window"]
             and len(commit["tables"]) == 7, "ORIGINAL_COMMIT_BINDING_DRIFT:" + str(path))
        for ref in commit["tables"].values():
            p = Path(ref["path"])
            need(p.parent == folder and p.resolve() == p, "OLD_COMMIT_REFERENCES_WRONG_OWNER")
            bodies.append(stat_only(p, ref["bytes"]))
        old_keys += commit["keys"]
        commit_refs.append(pin(path))
    logs = {}
    for path in out.glob("RUN_*.jsonl"):
        rows = [json.loads(line) for line in path.read_bytes().splitlines()]
        pid = rows[0]["pid"]
        need(pid in pids and pid not in logs and rows[0]["event"] == "START" and rows[0]["binding"] == binding,
             "UNKNOWN_OLD_RUN_OWNER")
        index = pids.index(pid)
        logged = [r for r in rows if r["event"] == "BLOCK_COMMITTED"]
        expected = offsets[index * 12:(index + 1) * 12]
        need([(r["native"], r["offset"], r["keys"]) for r in logged] ==
             [(native, off, len(calendar[off:off + 4]) * 316) for off in expected]
             and [r["member"] for r in rows if r["event"] == "BEFORE_OPEN"] == (request["parts"] if index == 0 else []),
             "OLD_COMMIT_OR_PREPARED_READ_LOG_DRIFT")
        logs[pid] = pin(path)
    need(set(logs) == set(pids), "MISSING_ORIGINAL_A_RUN_LOG")
    return {
        "status": "READ_ONLY_COLD_RESUME_A_THEN_ORIGINAL_B",
        "scope": f"tech265.44.{year}.{native}", "year": year, "native": native, "old_output": str(out),
        "frozen_days": calendar, "date_catalogue": pin(catalogue_path), "frozen_observation_keys": 316 * n_days,
        "old_offsets": offsets, "old_keys": old_keys, "missing_offsets": all_offsets[kept:],
        "missing_keys": n_days * 316 - old_keys, "original_b_fixed_samples": len(samples),
        "a_b_source": {"annual": pin(Path(sys.modules["annual"].__file__)), "entry": pin(Path(entry.__file__)),
                       "adapter_and_control": controls},
        "retained_binding": binding, "frame": [pin(out / "SCOPE.json"), pin(frame / "BOUNDARY.json"),
                                                   pin(frame / "window_manifest.json")],
        "old_body_identity_without_read": bodies, "old_commit_metadata": commit_refs,
        "old_actual_a": [a | {"run": logs[a["pid"]]} for a in old],
        "recovery": migration(group, Path(old[-1]["error"]["path"])),
        "limits": {k: request[k] for k in ("threads", "rss_cap", "output_cap", "disk_reserve")},
        "calendar_metadata": request["calendar"], "input_complete": request["input_complete"],
        "native_index": request["native_index"], "prepared_parts_prohibited": request["parts"],
        "final_acceptance": "WAITING_FOR_NEW_ACTUAL_A_AND_ORIGINAL_B_PROCESS_WAITS",
        "market_or_prepared_body_reads": 0, "production_lock_opened": False, "formal_credit": 0,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("year", choices=LANES)
    args = cli.parse_args()
    protected_reads()
    print(json.dumps(collect(args.year), ensure_ascii=False, indent=2))
