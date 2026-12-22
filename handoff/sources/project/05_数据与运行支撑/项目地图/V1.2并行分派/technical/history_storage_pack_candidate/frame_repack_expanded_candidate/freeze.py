"""Freeze this coverage-stratified selection from original receipts and committed output pins."""
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
STATS = FACTOR / "技术265进度统计"
BASELINE = STATS / "技术265存储_2026-12-09_0529实测.json"
BASELINE_SHA = "0076177e2615063a2579b0af4c424f87d4e41141c0ef3cb1614b602681bfb0dd"
PROGRESS = STATS / "技术265进度_当前.json"
PROGRESS_SHA = "85b02a4bea6510b07346b06833e13e8c2733de11e824e56807685e2c7bc07a70"
INITIAL = HERE / "frame_repack_initial.py"
INITIAL_SHA = "096f354da2f3fbabd7b6c87b15e16a26bcf5dd5a23f5db68fa9e5b0e72191600"
AXES = (
    ("2010", 109505, "early-dense-252"), ("2013", 193836, "inner-early-dense-252"),
    ("2024", 641950, "late-118-observations-84pct-finite"), ("2010", 122760, "early-sparse-23"),
    ("2012", 188076, "inner-early-103-observations"), ("2025", 641950, "late-250-same-id-as-2024"),
)
BOUNDED_BUNDLES = {
    "bundle-1": ("2010-109505", "2024-641950"),
    "bundle-2": ("2013-193836", "2012-188076"),
    "bundle-3": ("2010-122760", "2025-641950"),
}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def sha(data):
    return sha256(data).hexdigest()


def pin(path, payload=None):
    need(path.resolve() == path and path.is_file(), "EXACT_CANONICAL_FILE:" + str(path))
    data = path.read_bytes() if payload is None else payload
    return {"path": str(path), "bytes": len(data), "sha256": sha(data)}


def original_json(path, expected=None):
    need(path.suffix == ".json" and path.resolve() == path, "JSON_METADATA_ONLY")
    raw = path.read_bytes()
    ref = pin(path, raw)
    need(expected in (None, ref), "ORIGINAL_METADATA_SHA:" + str(path))
    return ref, json.loads(raw)


def stamp(path):
    s = path.stat()
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_blocks]


def native_exit(folder, role):
    wp, w = original_json(folder / f"{role}.exit.json")
    lp, launch = original_json(folder / f"{role}.launch.json")
    need(w["source"] == "OWN_SUBPROCESS_WAIT" and type(w["native_exit"]) is int and w["native_exit"] == 0
         and w["reason"] is None and w["identity"] == launch["identity"]
         and w["pid"] == launch["pid"] == w["identity"][0], "ACTUAL_NATIVE_WAIT_REQUIRED:" + str(folder))
    return {"launch": lp, "wait": wp, "pid": w["pid"]}


def scope(year, native, density, progress):
    row, = (r for r in progress["computed_rows"] if (r["year"], r["native"]) == (year, native))
    passed, = (r for r in progress["accepted_rows"] + progress["zero_sample_rows"]
               if (r["year"], r["native"]) == (year, native))
    root = Path(row["output"])
    owner = root.parent.parent
    need(root == owner / "runs" / str(native) and root.is_relative_to(GOAL) and root.resolve() == root
         and native not in {122988, 123820, 641563}, "ORIGINAL_OWNER_PATH_AND_EXCLUSIONS")
    ready_ref, ready = original_json(root / "READY.json")
    scope_ref, scope_doc = original_json(root / "SCOPE.json")
    child, = ready["natives"]
    child_path = root / str(native) / "READY.json"
    _, child_doc = original_json(child_path, child)
    binding = ready["binding"]
    need(ready["keys"] == child_doc["keys"] == row["keys"] == passed["keys"]
         and ready["states"] == child_doc["states"] and sum(ready["states"].values()) == row["keys"]
         and binding == child_doc["binding"] == scope_doc and binding["scope"] == [native]
         and binding["mode"] == "prepared_real" and binding["format"] == "NATIVE_SHARED_COMPACT_V1",
         "NO_PARTIAL_NO_FIXTURE_FROZEN_READY_ONLY")
    files = {root / "READY.json": ready_ref, root / "SCOPE.json": scope_ref, child_path: child}
    days = []
    for ref in child_doc["blocks"]:
        p = Path(ref["path"])
        _, block = original_json(p, ref)
        need(p.parent.parent == child_path.parent and p.name == "COMMIT.json"
             and block["native"] == native and block["binding"] == binding
             and block["keys"] == len(block["dates"]) * 316 and len(block["tables"]) == 7, "ORIGINAL_NATIVE_COMMIT_PIN")
        files[p] = ref
        for table in (*block["tables"].values(), block["window"]):
            src = Path(table["path"])
            need((src.parent == p.parent or src == child_path.parent / "coordinate_window.parquet")
                 and src.suffix == ".parquet" and src.resolve() == src and src.is_file()
                 and files.setdefault(src, table) == table, "OWNED_PRODUCT_ONLY")
        days.extend(block["dates"])
    catalogue_ref, catalogue = original_json(GOAL / "technical_full_history_scope_v1" / f"{year}.json")
    job, = (r for r in catalogue["jobs"] if r["native"] == native)
    need(len(days) == len(set(days)) == job["observations"] and job["component_keys"] == row["keys"]
         and job["observation_dates_sha256"] == sha(json.dumps(sorted(days), separators=(",", ":")).encode()),
         "EXACT_FROZEN_OBSERVATION_DATES")
    b = native_exit(owner / "native" / str(native), "check")
    br, bdoc = original_json(owner / f"CHECK_{native}.json")
    numerical = passed.get("samples", 0)
    need(bdoc["ready"] == ready_ref and bdoc["counts"] == {
         "structure": {"mode": "full", "checked": row["keys"], "expected": row["keys"], "differences": 0},
         "numeric": {"mode": "prespecified_sample", "checked": numerical, "expected": numerical, "differences": 0},
    }, "ORIGINAL_B_COUNTS_AND_READY_PIN_REQUIRED")
    if "check_proof" in passed:
        expected = passed["check_proof"]
        need(b["launch"] == expected["launch"] and b["wait"] == expected["exit"] and b["pid"] == expected["pid"],
             "ACCEPTANCE_INVENTORY_ACTUAL_B_MISMATCH")
    a = []
    for stage in sorted((owner / "native").glob(f"{native}_segment*")):
        ar, phase = original_json(owner / "segments" / f"{stage.name}.json")
        actual = native_exit(stage, "compute")
        need(phase["pid"] == actual["pid"] and phase["native"] == native, "ORIGINAL_A_RESULT_WRONG_PID")
        a.append(actual | {"receipt": ar, "complete": phase["result"]["complete"], "keys": phase["result"]["keys"],
                           "ready": phase["result"].get("ready")})
    need(a and all(not step["complete"] for step in a[:-1]) and a[-1]["complete"] is True
         and a[-1]["keys"] == row["keys"] and a[-1]["ready"] == ready_ref, "ORIGINAL_FINAL_A_REQUIRED")
    members = {}
    label = f"{year}-{native}"
    for path, ref in files.items():
        s = stamp(path)
        need(path.is_relative_to(root) and s[2] == ref["bytes"], "OWNED_MEMBER_IDENTITY_OR_SIZE_CHANGED")
        members[label + "/" + path.relative_to(root).as_posix()] = ref | {"stamp": s}
    return {"year": year, "native": native, "label": label, "density_selection": density,
            "days": len(days), "keys": row["keys"], "blocks": len(child_doc["blocks"]),
            "states": ready["states"], "frozen_catalogue": catalogue_ref, "b": b | {"receipt": br, "samples": numerical},
            "a": a, "members": members, "original_root": str(root)}


if __name__ == "__main__":
    progress_ref, progress = original_json(PROGRESS)
    baseline_ref, baseline = original_json(BASELINE)
    initial_ref = pin(INITIAL)
    need(progress_ref["sha256"] == PROGRESS_SHA and baseline_ref["sha256"] == BASELINE_SHA
         and initial_ref["sha256"] == INITIAL_SHA, "PREDECLARED_INPUT_OR_BENCHMARK_METHOD_DRIFT")
    scopes = [scope(*axis, progress) for axis in AXES]
    need(pin(PROGRESS) == progress_ref, "LIVE_PROGRESS_METADATA_CHANGED_DURING_FREEZE")
    print(json.dumps({
        "status": "FROZEN_SIX_ORIGINAL_A_B_ACCEPTED_SECURITY_YEARS_BEFORE_PACKING",
        "inventory": progress_ref, "baseline": baseline_ref, "previous_budget_bytes_per_key":
            baseline["available_bytes_per_remaining_key_at_execution_floor"],
        "repack_code": initial_ref, "missing_year_interval": "2014–2023",
        "scope_keys": sum(row["keys"] for row in scopes), "scopes": scopes,
        "source_logical_bytes": sum(r["bytes"] for s in scopes for r in s["members"].values()),
        "workload": "single-thread zstd 19 long25, one lane, per security-year and joined",
        "new_factor_calls": 0, "market_bodies_read_by_freeze": 0, "formal_credit": 0,
    }, ensure_ascii=False, indent=2))
