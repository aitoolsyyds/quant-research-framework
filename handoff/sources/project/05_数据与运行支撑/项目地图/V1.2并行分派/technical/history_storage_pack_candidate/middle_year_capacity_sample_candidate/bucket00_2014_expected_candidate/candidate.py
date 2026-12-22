"""Prepare and probe only the original TECH265 00/2014 expected entry in isolation."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import inspect
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
ROOT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = ROOT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
GEN_SHA = "4475e6fe158aab7f005e3e779c4a4ff123c6e25a04867036ad2e2f820775e024"
BOARD = FACTOR / "中控/新中控接手_2026-12-01"
PRIVATE = HERE / "isolated_00_2014_metadata"
ORIGINAL_OWNER = GENERIC / "scopes/bucket_00/2014"
SCOPE = "tech265.00.2014"
CASE = GOAL / "technical_remaining_buckets_scope_v1/bucket_00/2014/SCOPE.json"
PREVIOUS = GOAL / "technical_generic_expected_eight_queue_v1"
PROBE_STATUS = "PRIVATE_EXACT_UNCHANGED_EXPECTED_ENTRY_PROBED_NO_MARKET_BODY"
DENIAL = "WAIT_EXACT_00_2014_TECH265_B_PREPRODUCTION_D74_INPUT_SCOPE_APPROVAL"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path):
    require(path.resolve() == path and path.stat().st_size <= 32 << 20, "EXACT_BOUNDED_CONTROL:" + str(path))
    return json.loads(path.read_bytes())


def pin(path):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha256(path.read_bytes()).hexdigest()}


def main():
    require(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_PREPARATION_ONLY")
    require(sys.argv[1:] in (["prepare"], ["probe"], ["expected"]), "USE_PREPARE_PROBE_OR_EXPECTED")
    operation = sys.argv[1]
    frozen = read(CASE)
    carrier = read(GENERIC / "CARRIER_00.json")
    controls = {
        Path(frozen["qualification_array"]["path"]): frozen["qualification_array"],
        Path(carrier["calendar"]["path"]): carrier["calendar"],
    }
    opened_body = set()

    def guard(event, args):
        if event.startswith(("socket.", "fcntl.")) or event in {"subprocess.Popen", "os.system", "os.fork"}:
            raise PermissionError("PRIVATE_METADATA_AND_IMPORT_ONLY")
        if event in {"os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link", "os.chmod", "os.mkdir"}:
            touched = Path(os.fsdecode(args[0])).resolve()
            if event != "os.mkdir" or touched != PRIVATE:
                raise PermissionError("PRIVATE_METADATA_NO_OTHER_MUTATIONS:" + str(touched))
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        if args[2] & (os.O_CREAT | os.O_WRONLY | os.O_RDWR | os.O_TRUNC | os.O_APPEND):
            if not path.is_relative_to(PRIVATE):
                raise PermissionError("EXACT_PRIVATE_WRITE_ROOT:" + str(path))
        if path.suffix in {".parquet", ".lock", ".npy", ".npz", ".zip", ".gz", ".csv", ".arrow"}:
            if path not in controls:
                raise PermissionError("NO_D74_MARKET_BODY_OR_PRODUCTION_LOCK:" + str(path))
            opened_body.add(str(path))

    sys.addaudithook(guard)
    for path, ref in controls.items():
        require(pin(path) == ref, "FROZEN_PUBLIC_CALENDAR_OR_QUALIFICATION_DRIFT")
    require(not os.path.lexists(ORIGINAL_OWNER), "PRESERVE_NOW_EXISTING_CANONICAL_OWNER")
    a44 = BOARD / "PRICE265首次真实验收方法与输入采用_v1.json"
    c188 = BOARD / "C93技术188桶00实际演算放行_v1.json"
    c77 = BOARD / "C97递归77桶00实际计算放行_v1.json"
    old02 = read(PREVIOUS / "PLAN.json")
    old64 = GOAL / "technical_generic_expected64_queue_v1/PLAN.json"
    require(not any(r["bucket"] == 0 and str(r["year"]) == "2014" for plan in (old02, read(old64)) for r in plan["scopes"]),
            "NEW_EXACT_SCOPE_EVIDENCE_NEEDS_ORIGINAL_CONTROLLER_REVIEW")
    real02 = PREVIOUS / "RESULT_2014.json"
    source = read(real02)
    old_exit = Path(source["exit"]["path"])
    old_cfg = read(old_exit)
    require(source["bucket"] == 2 and source["year"] == "2014" and source["samples"] == 60 and pin(old_exit) == source["exit"]
            and old_cfg["native_exit"] == 0 and old_cfg["source"] == "OWN_SUBPROCESS_WAIT", "RETAIN_EXACT_REAL_BUCKET02_EVIDENCE")
    require(read(a44)["new_full_production_enabled"] is False and
            not set(p["path"] for p in read(a44)["allowed_input_bodies"]).intersection(p["path"] for p in carrier["parts"]),
            "ORIGINAL_PRICE265_METHOD_FILE_IS_44_2010")
    require(read(c188)["status"] == "C93_EXACT_FIRST_BUCKET_PRICE188_REAL_VALUES_RELEASED" and
            read(c77)["status"] == "C97_REGISTERED_FIXED_SEED77_BUCKET00_REAL_CALC_RELEASED" and
            read(c188)["input_parts"] == read(c77)["input_parts"] == carrier["parts"],
            "OTHER_PURPOSE_SAME_CONTAINER_PROOF_DRIFT")

    path = GENERIC / "generic.py"
    require(pin(path)["sha256"] == GEN_SHA, "PINNED_GENERIC_SOURCE_CHANGED")
    spec = spec_from_file_location("_private_unmodified_technical_generic", path)
    g = module_from_spec(spec)
    spec.loader.exec_module(g)
    def private_binding(func, before, after):
        raw = inspect.getsource(func)
        require(raw.count(before) == 1, "EXACT_ORIGINAL_WRITE_ROOT_BINDING_DRIFT")
        ns = vars(g) | {"PRIVATE": PRIVATE}
        exec(compile(raw.replace(before, after), str(path), "exec"), ns)
        return ns[func.__name__]

    binder = private_binding(g.bind, "own=Path(item['write_path'])", "own=PRIVATE")
    verifier = private_binding(g.verify_binding, "Path(item['write_path'])==own", "PRIVATE==own")
    if operation == "prepare":
        require(not os.path.lexists(PRIVATE), "PRESERVE_EXISTING_PRIVATE_SCOPE")
        require(binder(0, "2014") == PRIVATE, "EXACT_PRIVATE_BIND_DESTINATION")
    scope = verifier(PRIVATE)
    expectation = g.bound("expected", PRIVATE)
    pre = read(PRIVATE / "PRESPECIFIED_READY.json")
    target = read(PRIVATE / "TARGETS.json")
    require((scope["bucket"], scope["year"], scope["keys"], scope["components"], pre["sample_cases"], len(pre["samples"])) ==
            (0, "2014", 3093640, 316, 60, 15), "EXACT_PRIVATE_ORIGINAL_00_2014_SCOPE")
    require(len(target["targets"]["123136"]) == 252 and expectation.PROJECTED_STATUS == "FROZEN_INDEPENDENT_PRICE_EXPECTED_2014_BUCKET0",
            "EXACT_UNMODIFIED_EXPECTED_LABELS_AND_TARGETS")
    qualified = {x["native"] for x in pre["samples"]}
    result = {"status": DENIAL if operation == "expected" else PROBE_STATUS, "scope": SCOPE,
              "approved_missing": "original coordinator authority for exact TECH265 00/2014 independent expected role and pinned D74 parts",
              "expected_contract": {"items": 60, "coordinates": 15, "sample_natives": sorted(qualified),
                  "prepared_parts_all_required_by_original_oracle": len(carrier["parts"]), "prepared_bytes": carrier["prepared_bytes"],
                  "required_parts": carrier["parts"], "expected_label": expectation.PROJECTED_STATUS},
              "original_owner": str(ORIGINAL_OWNER),
              "private_metadata": {name: pin(PRIVATE / name) for name in ["TARGETS.json", "PRESPECIFIED_READY.json", "SCOPE_READY.json", "EXPECTED_RELEASE.json"]},
              "other_purpose_same_12_files": [pin(c188), pin(c77)], "original_exact_price265_44_2010_method": pin(a44),
              "original_02_2014_native_exit": source["exit"], "only_original_read_controls_opened": sorted(opened_body),
              "local_free_bytes": shutil.disk_usage(HERE).free, "oracle_started": False,
              "market_body_opened": False, "production_started": False, "formal_credit": 0}
    return result, 75 if operation == "expected" else 0


if __name__ == "__main__":
    try:
        result, code = main()
    except (OSError, AssertionError, ValueError, KeyError) as exc:
        result, code = {"status": "PRIVATE_PREPARATION_REFUSED", "reason": str(exc), "formal_credit": 0}, 1
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(code)
