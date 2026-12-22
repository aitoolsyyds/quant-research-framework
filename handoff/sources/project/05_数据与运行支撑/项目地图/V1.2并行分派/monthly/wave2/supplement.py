"""Compare the 671 original A92 samples absent from the B annual check."""
from collections import Counter
import ast
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import sys
import time

from isolated_entry import install_write_boundary
from resume_monthly import (HERE, HIST, LOCK, NATIVE, PIPE, SCOPE, checked,
                            doc, module, need, pin, save)

PLAN = HERE / "A_SUPPLEMENT_PLAN.json"
BASE = HERE / SCOPE
WORK = HERE / f"{SCOPE}.A"
B_HOME = HIST / "month61_remaining_preparation/bucket_34"
PHASES = ("input", "expected", "readback", "compare")


def old_oracle():
    plan = doc(PLAN)
    for key in ("adapter", "original_readset", "input_index", "original_B_receipt_preserved",
                "original_B_scope_preserved", "original_B_expected", "original_A_plan"):
        checked(plan[key])
    path = checked(plan["source_template"])
    source = path.read_text()
    prefix = source[source.index("def doc("):source.index("def prepare():")]
    changes = {
        "for year in ['2022','2023']:": "for year in [str(doc(PLAN)['year'])]:",
        "adapter.bootstrap(root,26)": "adapter.bootstrap(root,34)",
        "b.ACTIVE_BUCKET=26": "b.ACTIVE_BUCKET=34",
        "mod.original_metadata(r,26,original)": "mod.original_metadata(r,34,original)",
    }
    for before, after in changes.items():
        need(prefix.count(before) == 1, f"Frozen supplement adapter drift: {before}")
        prefix = prefix.replace(before, after)
    study = HIST.parent / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1"
    imports = source[:source.index("H=Path(__file__)")]
    namespace = {"H": WORK, "G": HIST, "N": study, "BH": B_HOME, "PLAN": PLAN, "MIB": 1 << 20}
    exec(compile(imports + prefix, str(path), "exec"), namespace)
    adapter, owned, input_kernel, qa, oracle, bindings, reader, scope, per, wanted = namespace["setup"](
        WORK, set(map(int, plan["per_native"]))
    )
    need(owned == WORK / "bucket_34" and set(map(tuple, plan["keys"])) == wanted
         and scope["independent_samples"] == plan["keys_count"] == 671
         and input_kernel.SELECTED_BYTES <= doc(B_HOME / "execution_scope.json")["budgets"]["encoded_prepared"],
         "Exact supplementary scope and resource budget")
    return owned, input_kernel, qa, oracle, reader, bindings, scope, per


def frozen_annual_binding():
    node = doc(BASE / f"{SCOPE}.native_plan.json")
    original = checked(node["isolated_binding"]["frozen_entry"])
    source = original.read_text()
    split = "adoption = node["
    prefix = source[source.index(split):source.index("env = dict(")]
    sys.path.insert(0, str(PIPE / "month61_first_batch_adoption_v1"))
    import annual
    import annual_entry as first
    from controls import bound, read

    namespace = {"ast": ast, "Path": Path, "PIPE": PIPE, "annual": annual, "first": first,
                 "bound": bound, "read": read, "scope": SCOPE, "bucket": 34, "year": 2025, "node": node}
    exec(compile(prefix, str(original), "exec"), namespace)
    return namespace["loaded"]


def compare(owned, scope, input_receipt, expected_result, expected_readback):
    runner, plan, _, _, validation = frozen_annual_binding()
    check, controls, kernel, prior_context, _ = validation
    output = BASE / "runs" / SCOPE
    ready_path = output / "producer_attempts/001/RESULT_READY.json"
    ready = doc(ready_path)
    note = ready["input_io"]
    counts = doc(BASE / "VERIFIED.json")["counts"]
    need(ready["key_count"] == counts["structure"]["checked"] and counts["numeric"]["checked"] == 1464,
         "Full B validation must precede supplementary comparison")
    versions = {"commit_schema_version": runner.COMMIT_VERSION, "commit_verifier_sha256": runner.VERIFIER_SHA,
                "checkpoint_launcher_sha256": runner.LAUNCHER_SHA, "checkpoint_runtime_config_sha256": runner.RUNTIME_SHA}
    product, payload = check.inspect_product(controls, output, plan, ready["commits"], note["identity"], versions)
    product["pid"] = note["pid"]
    versions["axis_sha256"] = runner.AXIS_CODE_SHA
    wanted = {tuple(key) for key in scope["years"]["2025"]["sample"]}
    summary = prior_context["summary"] | {
        "sample_keys": len(wanted),
        "sample_sha": hashlib.sha256(json.dumps(sorted(wanted), sort_keys=True, ensure_ascii=False,
                                               separators=(",", ":"), allow_nan=False).encode()).hexdigest(),
    }
    ip = doc(input_receipt)
    er = doc(expected_result)
    rb = doc(expected_readback)
    need(er["keys"] == rb["keys"] == len(wanted) == 671, "Supplementary numeric readback")
    expectation = WORK / "EXPECTED_READY.json"
    save(expectation, {"status": "A_PRESELECTED_SUPPLEMENT_EXPECTED_READBACK_READY", "keys": len(wanted),
                       "oracle": pin(expected_result), "readback": pin(expected_readback), "selection": pin(PLAN),
                       "source_contracts": er["source_contracts"], "original_B_expected_modified": False, "effects": False})
    profile = prior_context["annual"]["profile"] | {"sample": wanted, "sample_states": er["states_by_year"]["2025"]}
    refs = {str(p.relative_to(owned)): pin(p) for folder in ("verified_input_v1", "expected_v1")
            for p in (owned / folder).iterdir() if p.is_file()}
    ctx = prior_context | {"home": owned, "expected": pin(expectation), "refs": refs,
                           "rows": ip["prepared_sample_rows"], "sample_total": len(wanted), "summary": summary,
                           "annual": {"plan": plan, "profile": profile}}
    comparison = WORK / "comparison"
    comparison.mkdir()
    row, result, readset = check.compare_native(
        controls, ctx, ip["public_reference_checkpoints"], product, payload, pin(ready_path), versions,
        [pin(BASE / "VERIFIED.json"), pin(PLAN), pin(expectation)], comparison, kernel
    )
    need(row["sample_keys"] == len(wanted) and row["differences"] == {"structure": 0, "sample": 0},
         "Supplementary comparison differences")
    save(WORK / "VERIFIED.json", {"scope": SCOPE, "keys": len(wanted), "summary": row, "result": result,
                                 "readset": readset, "expectation": pin(expectation), "formal_write": False})


def child(phase):
    install_write_boundary(WORK)
    owned, input_kernel, qa, oracle, reader_type, bindings, scope, per = old_oracle()
    reader = reader_type()
    stats = Counter()
    receipt = owned / "verified_input_v1/input_receipt.json"
    expected = owned / "expected_v1/oracle_receipt.json"
    readback = owned / "expected_v1/readback_receipt.json"
    if phase == "input":
        owned.mkdir(parents=True, exist_ok=False)
        result = input_kernel.input_pass(qa, oracle, reader, stats)
        need(result["selected_natives"] == len(per) and reader.bytes["payload"] == input_kernel.SELECTED_BYTES,
             "Exact prepared input readback")
        save(receipt, result | {"stats": stats, "bytes": reader.bytes, "code_bindings": bindings,
                                "read_events": list(reader.reads.values()), "production_result_opens": 0, "effects": False})
    elif phase in ("expected", "readback"):
        value = doc(receipt)
        checked(value["sample"])
        need(value["status"] == "PASS_INPUT_ONLY", "Input QA failed")
        if phase == "expected":
            result = oracle.compute(reader, value, stats)
            path = expected
        else:
            result = oracle.readback(reader, value, pin(expected), stats)
            path = readback
        need(result["keys"] == 671, "Supplementary sample count")
        save(path, result | {"scope_keys": pin(PLAN), "code_bindings": bindings, "stats": stats, "effects": False})
    else:
        compare(owned, scope, receipt, expected, readback)


def run():
    node = doc(BASE / f"{SCOPE}.native_plan.json")
    checked(doc(BASE / "VERIFIED.json")["receipt"])
    WORK.mkdir()
    env_tmp = WORK / "scratch"
    env_tmp.mkdir()
    os.environ["TMPDIR"] = str(env_tmp)
    native = module("_frozen_supplement_supervisor", NATIVE)
    native.ID, native.ATTEMPT = SCOPE, 1
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, native.stop)
    with LOCK.open("a") as heavy:
        deadline = time.monotonic() + 900
        while True:
            try:
                fcntl.flock(heavy, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Shared heavy flock still held") from None
                time.sleep(3)
        need(os.fstat(heavy.fileno()).st_ino == LOCK.stat().st_ino, "Heavy lock inode")
        for phase in PHASES:
            control = WORK / phase
            control.mkdir()
            native.HERE = control
            task = node["task"] | {
                "cwd": str(WORK), "outputs": [str(WORK)],
                "command": [sys.executable, "-B", "-u", str(Path(__file__).resolve()), "child", phase],
            }
            node_phase = node | {"task": task, "work_resource": node["check_resource"]}
            native.phase(control / "state", node_phase, "compute", heavy.fileno())


if __name__ == "__main__":
    if sys.argv[1:] == ["preflight"]:
        print(json.dumps({"keys": len(old_oracle()[6]["years"]["2025"]["sample"]), "computed": False}))
    elif sys.argv[1:] == ["run"]:
        run()
    elif len(sys.argv) == 3 and sys.argv[1] == "child" and sys.argv[2] in PHASES:
        child(sys.argv[2])
    else:
        raise SystemExit("Use preflight or run")
