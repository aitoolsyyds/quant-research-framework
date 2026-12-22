"""Audit actual rebound names and exercise original A/B preparation without body reads."""

from dis import get_instructions
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import CodeType, FunctionType
import json
import os
import sys


HERE = Path(__file__).resolve().parent


def audit_functions(root, namespace):
    seen, missing, checked = set(), set(), set()

    def instructions(code):
        for op in get_instructions(code):
            if op.opname in {"LOAD_GLOBAL", "LOAD_NAME"}:
                yield op.argval
        for child in code.co_consts:
            if isinstance(child, CodeType):
                yield from instructions(child)

    def one(value):
        function = getattr(value, "__wrapped__", value)
        if not isinstance(function, FunctionType):
            return
        code = function.__code__
        origin = Path(code.co_filename)
        if not origin.is_relative_to(root):
            return
        pin = (id(code), id(function.__globals__))
        if pin in seen:
            return
        seen.add(pin)
        checked.add(str(origin.relative_to(root)) + ":" + code.co_qualname)
        for name in instructions(code):
            if name not in function.__globals__ and name not in function.__builtins__:
                missing.add((code.co_qualname, name))
            elif name in function.__globals__:
                one(function.__globals__[name])
        for cell in function.__closure__ or ():
            try:
                one(cell.cell_contents)
            except ValueError:                       # uninitialized closure cell
                continue

    for candidate in namespace.values():
        one(candidate)
    return {"functions_checked": len(seen), "function_sources": sorted(checked),
            "missing_globals": [{"function": function, "name": name} for function, name in sorted(missing)]}


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__
    path = HERE / "managed.py"
    spec = spec_from_file_location("_wave31_retry003_actual_scope_audit", path)
    m = module_from_spec(spec)
    sys.modules[spec.name] = m
    spec.loader.exec_module(m)
    witness = m.bound(m.sealed(m.RETRY002_FAILED, m.RETRY002_FAILED_SHA))
    scope_stage = m.RETRY002_HOME / "STAGING.json"
    stage_ref = witness["source_files"]["STAGING.json"]
    need = m.need
    need(m.P.pin(scope_stage) == stage_ref and not m.HOME.exists(), "EXACT_NONPRODUCTION_METADATA_FIXTURE_REQUIRED")
    stage = m.bound(stage_ref)
    before = {key: m.P.pin(Path(ref["path"])) for key, ref in witness["formal_books"].items()}
    need(before == witness["formal_books"], "FORMAL_BOOKS_MOVED_BEFORE_METADATA_REHEARSAL")
    # Select the already sealed stage for read-only fixture execution. The new
    # production attempt continues to use its own STAGING.json in other processes.
    m.STAGING = scope_stage
    rt = m.runtime()
    supervisor = rt["load"]("_wave18_original_phase_supervisor", rt["SUPERVISOR"],
                            rt["PINNED_CODE"][rt["SUPERVISOR"]])
    checker = rt["check"].__globals__["frozen"].check_fiscal
    producer = rt["R"].frozen.ORIGINAL

    probes = {"wrapper": vars(m), "native_scope": rt, "phase_scope": vars(supervisor),
              "native_proof": vars(rt["ENGINE"]),
              "independent_and_producer_prepare": {"comparator": checker.comparator,
                                                  "compare_month": checker.compare_month, "fiscal_run": producer.fiscal_run}}
    checks = {name: audit_functions(m.P.ROOT, namespace) for name, namespace in probes.items()}
    need(all(not row["missing_globals"] for row in checks.values()),
         "UNBOUND_INHERITED_GLOBALS:" + str({key: result["missing_globals"] for key, result in checks.items()}))
    frozen_inputs = {Path(row["path"]) for row in stage["prepared_manifest"]}
    forbidden_payloads = frozen_inputs | {Path(row["expected_rows"]["path"]) for row in stage["expected"].values()}
    qualification = stage["metadata_inputs"]["axis"]
    allowed_binary_metadata = Path(qualification["path"])
    need(allowed_binary_metadata.name == "eligibility_axes.npz" and qualification["bytes"] == 118206
         and qualification["sha256"] == "560038328d109fcfe489b55ec818b357917af1ea8d6e4c7f09a4f2a3518ac9f0"
         and allowed_binary_metadata not in forbidden_payloads, "EXACT_STAGED_FROZEN_QUALIFICATION_AXIS_REQUIRED")
    qualification_opens = []

    def readonly(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            access = Path(os.fsdecode(args[0])).resolve()
            safe = not (args[2] & (os.O_CREAT | os.O_TRUNC | os.O_APPEND | os.O_WRONLY | os.O_RDWR))
            need(safe and access not in forbidden_payloads and
                 (access == allowed_binary_metadata or access.suffix.lower() not in (".lock", ".parquet", ".gz", ".npz", ".zst")),
                 "FROZEN_PREPARATION_REFUSES_SOURCE_BODY_LOCK_OR_WRITE:" + str(access))
            if access == allowed_binary_metadata:
                qualification_opens.append(str(access))
        need(not event.startswith(("socket.", "fcntl.", "subprocess.")) and event not in
             {"os.mkdir", "os.remove", "os.rename", "os.link", "os.symlink"}, "FROZEN_PREPARATION_REFUSES_SIDE_EFFECT")

    sys.addaudithook(readonly)
    need(m.P.pin(allowed_binary_metadata) == qualification, "ORIGINAL_FROZEN_QUALIFICATION_AXIS_SHA_DRIFT")
    policy_ref, policy, old, plan = rt["frozen_controls"]()
    rows = plan["calculation_plan"]
    need(policy_ref == stage["policy"] and rows["prepared"] == stage["prepared_manifest"]
         and len(rows["prepared"]) == 709 and rows["read_once_prepared_bytes"] == 350760923
         and rows["month_keys"] == 951264
         and plan["independent_ready"] == {month: entry["ready"] for month, entry in stage["expected"].items()},
         "ACTUAL_FROZEN_CONTROLS_NOT_EXACT_RETRY_STAGE")
    for month, row in rows["months"].items():
        calendar = stage["calendar"][month]
        need((row["decision_at"], row["total_keys"], row["key_sha256"]) ==
             (calendar["decision_at"], calendar["keys"], calendar["full_key_sha256"]),
             "ACTUAL_FROZEN_A_CALENDAR_OR_KEYSET_CHANGED:" + month)
    checker_ref = m.P.pin(Path(checker.__file__))
    producer_ref = m.P.pin(Path(producer.__file__))
    need(checker_ref == stage["independent_adapter"] and producer_ref == stage["producer"],
         "ACTUAL_ORIGINAL_A_B_METHOD_NOT_STAGED")
    original_comparison = checker.comparator(policy)
    code, reader, schema, wire = original_comparison
    need(isinstance(code, CodeType) and reader.__name__ == "Partition" and len(wire) == 162 and bool(schema),
         "ACTUAL_ORIGINAL_B_COMPARATOR_PREPARATION_FAILED")
    need({key: m.P.pin(Path(ref["path"])) for key, ref in witness["formal_books"].items()} == before
         and not m.HOME.exists(), "PRODUCTION_OR_FORMAL_FOOTPRINT_CHANGED")
    print(json.dumps({"status": "ACTUAL_ORIGINAL_A_AND_B_PREPARATION_AND_REBOUND_GLOBALS_PASSED",
                      "binding_stage": stage_ref, "module_audits": checks, "producer": producer_ref,
                      "independent_adapter": checker_ref, "frozen_keys": rows["month_keys"],
                      "frozen_prepared_files": len(rows["prepared"]), "independent_fixed_samples": 5832,
                      "original_B_compiled_comparator": code.co_filename, "B_source_count": len(wire),
                      "only_binary_metadata_allowed": {"kind": "frozen_eligibility_axis", "ref": qualification,
                                                       "raw_file_opens": len(qualification_opens)},
                      "prepared_and_oracle_body_opens": 0, "production_lock_opened": False,
                      "production_started": False, "formal_written": False, "production_stage_exists": False},
                     ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
