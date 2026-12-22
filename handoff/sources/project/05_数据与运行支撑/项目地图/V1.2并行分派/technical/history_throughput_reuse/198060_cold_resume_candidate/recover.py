"""Reopen exactly the 198060 / 2010 frozen checkpoint and retain its 37 ancestors."""
import ast
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from audit44 import FACTOR, PREP, PROD, PROJECT, exact, load, need, pin, read_sides, readiness

NATIVE = 198060
SCOPE = "tech265.44.2010/198060"
OUTPUT = PREP / "runs/198060"
FOLDER = OUTPUT / str(NATIVE)
RUNTIME = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_递归77共享上下文_v28"
BINDINGS_SHA = "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7"
OPERATOR = "A_多字段48技术组件_v7"
FROZEN_END = 63
PHASES = {"A-001": (37, 49), "A-002": (49, 61), "A-003": (61, 63), "B-001": (63, 63)}
CAP = 1 << 30
ISSUER = "REF_REDACTED"
LOCK = HERE.parents[2] / "v12-heavy.lock"
PLAN = HERE / "PREFLIGHT.json"


def observe_operator():
    bindings_ref, bindings = load(RUNTIME / "bindings.json")
    need(bindings_ref["sha256"] == BINDINGS_SHA, "ORIGINAL_RECURSIVE_REGISTRY_PIN")
    group = bindings["groups"][OPERATOR]
    ref = group["operator"]
    path = Path(ref["path"])
    old = PROJECT / "02_因子研究与量化选股" / path.relative_to(FACTOR)
    the_alias = PROJECT / "02_因子研究与量化选股"
    need(the_alias.is_symlink() and the_alias.resolve() == FACTOR and old.resolve() == path
         and old.stat().st_ino == path.stat().st_ino and old.stat().st_dev == path.stat().st_dev
         and pin(path) == ref and ref in bindings["public_code_pins"], "OLD_OPERATOR_ALIAS_OR_ORIGINAL_PIN_DRIFT")
    return {"binding": bindings_ref, "recursive_source": pin(RUNTIME / "component.py"),
            "canonical_operator": ref, "legacy_operator": str(old),
            "alias": {"path": str(the_alias), "target": os.readlink(the_alias), "inode": the_alias.lstat().st_ino}}


def current_blocks():
    expected = list(range(248, -1, -4))
    offsets = [offset for offset in expected if (FOLDER / f"block_{offset:03}" / "COMMIT.json").is_file()]
    need(offsets == expected[:len(offsets)] and set(FOLDER.glob("block_*")) ==
         {FOLDER / f"block_{offset:03}" for offset in offsets}, "PRESERVE_INEXACT_OR_UNCOMMITTED_BLOCKS")
    return offsets


def preflight():
    ref, prep, original, rows = read_sides()
    native = prep["source_map"][str(NATIVE)]
    own = [row for row in rows if row["key"][1] == f"SHARADAR:{NATIVE}"]
    old = readiness(native, original["native_schedule"][str(NATIVE)], own)
    seen = [row["pid"] for row in old["a_phases"]]
    need(old["status"] == "PARTIAL_PRESERVE_ORIGINAL_FAILURE" and old["committed_keys"] == 46768
         and old["planned_keys"] == 79632 and old["planned_blocks"] == FROZEN_END and not own
         and old["committed_offsets"] == list(range(248, 103, -4))
         and (old["first_date"], old["last_date"]) == ("2010-01-04", "2010-12-31")
         and [p["end_code"] for p in old["a_phases"]] == [0, 0, 0, 1], "OLD_198060_EXACT_37_COMMITTED_PREFIX")
    logs = {}
    offsets = old["committed_offsets"]
    for logfile in OUTPUT.glob("RUN_*.jsonl"):
        text = logfile.read_bytes()
        lines = [json.loads(line) for line in text.splitlines()]
        pid = lines[0]["pid"]
        need(pid in seen and pid not in logs and lines[0]["event"] == "START"
             and lines[0]["binding"] == native["expected_binding"], "UNEXPECTED_OLD_OWNER_OR_START_LOG")
        number = seen.index(pid)
        chosen = offsets[number * 12:(number + 1) * 12]
        actual = [row["offset"] for row in lines if row["event"] == "BLOCK_COMMITTED"
                  and row["native"] == NATIVE and row["keys"] == 1264]
        opens = [row["member"] for row in lines if row["event"] == "BEFORE_OPEN"]
        need(actual == chosen and (opens == original["real_prepared_parts"] if number == 0 else not opens),
             "OLD_ATOMIC_COMMIT_OWNERSHIP_OR_INPUT_ACCESS_CHANGED")
        logs[pid] = {"run": pin(logfile, text), "committed_offsets": actual, "prepared_opens": len(opens)}
    need(set(seen) == set(logs), "ONE_ORIGINAL_RUN_PER_ACTUAL_A_EXIT")
    old_error = PROD / "native/198060_segment004/compute.log"
    migration = observe_operator()
    content = old_error.read_bytes()
    need(("UNPINNED_PURE_CODE:" + migration["legacy_operator"]).encode() in content and
         not (PROD / "segments/198060_segment004.json").exists(), "A004_FAILURE_HISTORY_OR_NONEXISTENT_SUCCESS_CHANGED")
    source_set = [(FOLDER / "source_frame" / name) for name in ("BOUNDARY.json", "window_manifest.json", "window.parquet")]
    observed_stat = lambda p: {"path": str(p), "bytes": p.stat().st_size, "device": p.stat().st_dev, "inode": p.stat().st_ino}
    preserved = [pin(OUTPUT / "SCOPE.json"), *(r["run"] for r in logs.values()), pin(old_error, content),
                *[item[k] for item in old["a_phases"] for k in ("launch", "wait", "result") if k in item],
                pin(source_set[0]), pin(source_set[1]),
                *(pin(FOLDER / f"block_{off:03}" / "COMMIT.json") for off in offsets)]
    bounds = load(source_set[0])[1]["boundary"]
    need((bounds["coverage_start"], bounds["coverage_end"], bounds["namespace"], bounds["origin"])
         == ("1997-12-31", "2010-12-31", 1, "REAL"), "ORIGINAL_FULL_FROZEN_WINDOW_REQUIRED")
    stat_only = [observed_stat(source_set[2]), observed_stat(FOLDER / "coordinate_window.parquet")]
    need(current_blocks() == offsets, "CURRENT_198060_ANCESTORS_CHANGED")
    return {"status": "READ_ONLY_EXACT_37_PLUS_MISSING_26", "scope": SCOPE, "native": NATIVE, "period": "2010",
            "original_plan": ref, "old_execution_release": pin(PROD / "EXECUTION_RELEASE.json"),
            "old_preparation_release": pin(PREP / "PREPARATION_RELEASE.json"), "native_binding": native["expected_binding"],
            "old_output": str(OUTPUT), "old_key_count": 46768, "old_blocks": offsets, "old_phases": old["a_phases"],
            "old_ancestor_refs": sorted(preserved, key=lambda r: r["path"]), "stat_only_old_payloads": stat_only,
            "calendar_window": ["1997-12-31", "2010-12-31"], "dates": len(native["dates"]), "components": 316,
            "missing_offsets": list(range(100, -1, -4)), "missing_keys": 32864, "planned_final_keys": 79632,
            "bounded_phases": {code: list(span) for code, span in PHASES.items()}, "frozen_b_samples": 0,
            "migration": migration, "raw_or_prepared_opens": 0, "old_payload_reads": 0,
            "production_lock_opened": False, "production_started": False, "formal_credit": 0}


def verify_ancestors(plan, *, start):
    need(plan["scope"] == SCOPE and plan["native"] == NATIVE and plan["old_output"] == str(OUTPUT), "EXACT_RECOVERY_SCOPE")
    need(len(current_blocks()) == start and current_blocks()[:37] == plan["old_blocks"], "EXACT_COMMITTED_PREFIX_REQUIRED")
    for ref in plan["old_ancestor_refs"]:
        need(pin(Path(ref["path"])) == ref, "OLD_ANCESTOR_SHA_DRIFT:" + ref["path"])
    for ref in plan["stat_only_old_payloads"]:
        path = Path(ref["path"])
        st = path.stat()
        need((st.st_size, st.st_dev, st.st_ino) == (ref["bytes"], ref["device"], ref["inode"]), "OLD_PAYLOAD_IDENTITY_DRIFT")
    need(plan["migration"] == observe_operator(), "LEGACY_PATH_OR_OPERATOR_BINDING_DRIFT")
    need(not any(FOLDER.glob(".block_pending_*")) and not any(FOLDER.glob(".frame_pending_*")),
         "EXISTING_INCOMPLETE_STAGE_PRESERVE")
    ready = ((OUTPUT / "READY.json").is_file(), (FOLDER / "READY.json").is_file())
    need(ready == (start == FROZEN_END, start == FROZEN_END), "UNEXPECTED_READY_STATE")


def read_guard(plan, writable=()):
    _, _, original, _ = read_sides()
    forbidden = {Path(r["path"]).resolve() for r in original["real_prepared_parts"]}
    input_scope = exact(original["base_scope"]["scope"])
    calendar = Path(input_scope["calendar"]["path"]).resolve()
    forbidden.add(Path(input_scope["qual_npz"]["path"]).resolve())
    owned_files = {Path(r["path"]) for r in plan["old_ancestor_refs"] + plan["stat_only_old_payloads"]}
    owned_blocks = [FOLDER / f"block_{off:03}" for off in plan["old_blocks"]]
    def audit(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            need(path not in forbidden and "/parts/" not in str(path) and path.name not in ("v12-heavy.lock", "export.lock"),
                 "COLD_RESUME_FORBIDS_PREPARED_OR_PRODUCTION_LOCK_OPEN")
            need(path.suffix != ".parquet" or path.is_relative_to(FOLDER), "COLD_RESUME_OLD_CHECKPOINT_OR_OUTPUT_ONLY")
            need(not path.name.lower().endswith((".csv", ".csv.gz", ".npz", ".npy")) or path == calendar,
                 "COLD_RESUME_ONLY_FROZEN_CALENDAR_AMONG_TABLE_INPUTS")
            flags = args[2] if len(args) == 3 else 0
            paths = (path,) if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) else ()
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.chmod", "os.unlink"):
            paths = args[:1]
        elif event in ("os.rename", "os.link", "os.symlink"):
            paths = args[:2]
        else:
            return
        if event == "os.mkdir" and Path(os.fsdecode(paths[0])).resolve() == OUTPUT.parent and OUTPUT.parent.is_dir():
            return
        for value in paths:
            if isinstance(value, (str, bytes, os.PathLike)):
                p = Path(os.fsdecode(value)).resolve()
                need(any(p.is_relative_to(root) for root in writable) and p not in owned_files
                     and not p.is_relative_to(FOLDER / "source_frame")
                     and not any(p.is_relative_to(block) for block in owned_blocks), "COLD_RESUME_WRONG_WRITE_OWNER:" + str(p))
    sys.addaudithook(audit)


def real_operator_probe(plan):
    """Use the unedited recursive runtime to load the formerly refused module; no rows are evaluated."""
    evidence = plan["migration"]
    source = Path(evidence["recursive_source"]["path"])
    need(pin(source) == evidence["recursive_source"], "ORIGINAL_RECURSIVE_SOURCE_DRIFT")
    spec = spec_from_file_location("_original_b28_cold_path_check", source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    with module.isolated():
        runtime = module.Runtime(module.data())
        old = runtime.module("native", evidence["legacy_operator"])
        canonical = runtime.module("native", evidence["canonical_operator"]["path"])
        need(old is canonical and Path(old.__file__) == Path(evidence["canonical_operator"]["path"]),
             "CANONICAL_OPERATOR_NOT_REUSED_FOR_OLD_ALIAS")
        fake = Path(evidence["canonical_operator"]["path"]).with_name("non_frozen_tampering.py")
        try:
            runtime.module("native", fake)
        except ValueError as error:
            need(str(error).startswith("UNPINNED_PURE_CODE:"), "ORIGINAL_UNPINNED_REJECTION_DRIFT")
        else:
            raise ValueError("ORIGINAL_RECURSIVE_UNKNOWN_OPERATOR_ADMITTED")
        return {"same_real_module": True, "runtime_allowlist_rejects_unknown": True,
                "module_path": str(canonical.__file__), "loaded_code_pins": len(runtime.pins), "formula_calls": 0}


def a_phase(plan, name):
    start, end = PHASES[name]
    verify_ancestors(plan, start=start)
    sys.path.insert(0, str(PREP))
    import adapter
    original, _ = adapter.load_plan()
    need(original["source_map"][str(NATIVE)]["budget"] == {"output_bytes": 256 << 20, "rss_bytes": CAP,
         "threads": 2, "max_new_blocks": 12, "disk_reserve_bytes": 8 << 30}, "ORIGINAL_198060_BUDGET_DRIFT")
    result = adapter.compute_one_native(NATIVE, max_new=end-start)
    need(result["published"] == end-start and result["keys"] == end*1264 and result["opens"] == []
         and result["complete"] is (end == FROZEN_END), "COLD_RESUME_CHANGED_QUOTA_OR_REOPENED_INPUT")
    verify_ancestors(plan, start=end)
    return result


def b_phase(plan):
    verify_ancestors(plan, start=FROZEN_END)
    prep = exact(plan["original_plan"])
    source = next(r for r in prep["code_pins"] if r["path"].endswith("price265_full_native_adapter_v1/entry.py"))
    path = Path(source["path"])
    raw = path.read_bytes()
    need(pin(path, raw) == source, "ORIGINAL_B_CODE_DRIFT")
    sys.path[:0] = [str(path.parent), str(path.parents[2] / "tech265_capacity_checkpoint_wire_v2")]
    import entry
    from wire_book import WireBook
    code = raw.decode()
    body = ast.get_source_segment(code, next(node for node in ast.parse(code).body
        if isinstance(node, ast.FunctionDef) and node.name == "check_product"))
    old = "    wanted=16 if len(targets)==1 else 56"
    need(body.count(old) == 1, "ORIGINAL_B_ALL_OTHER_CHECKS_RETAINED")
    runtime = vars(entry) | {"Book": WireBook, "FROZEN_SAMPLE_KEYS": set()}
    exec(compile(body.replace(old, "    need(samples.keys()==FROZEN_SAMPLE_KEYS, 'ORIGINAL_198060_SAMPLE_SET')\n    wanted=0"),
                 str(path), "exec"), runtime)
    base, req, spec, _, _, oracle, stc, _, checker, targets = entry.basis()
    need(targets[NATIVE] == prep["source_map"][str(NATIVE)]["dates"], "ORIGINAL_B_EXACT_252_DATES")
    result = runtime["check_product"](base, req | {"target_sha256": plan["native_binding"]["schedule"], "chunk_days": 4},
                                      spec, oracle, stc, checker, {NATIVE: targets[NATIVE]}, OUTPUT)
    need(result == {"structure": {"mode": "full", "checked": 79632, "expected": 79632, "differences": 0},
                    "numeric": {"mode": "prespecified_sample", "checked": 0, "expected": 0, "differences": 0}},
         "ORIGINAL_B_79632_AND_ZERO_FIXED_SAMPLES_REQUIRED")
    verify_ancestors(plan, start=FROZEN_END)
    return {"counts": result, "ready": pin(OUTPUT / "READY.json"), "frozen_b_samples": 0, "formal_credit": 0}


if __name__ == "__main__":
    need(sys.argv[1:] == ["preflight"], "READ_ONLY_RECOVERY_COMMAND_AND_NO_DIRECT_A_OR_B")
    plan = preflight()
    read_guard(plan)
    print(json.dumps(plan | {"actual_code_only_probe": real_operator_probe(plan)}, ensure_ascii=False, indent=2))
