"""Read one pre-existing mapped44 output through the original B and no producer."""
import ast
from pathlib import Path
import json
import os
import resource
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from audit44 import HERE, PREP, exact, load, need, read_sides, readiness


PILOTS = {199660: (2844, 0), 123564: (63832, 12)}
BATCH_PIN = "5b9f7c24adaf3dd60a02fafdb175b48082d80006dfbe94231a59366efd0c9c7b"


def batch_scope():
    ref, audit = load(HERE / "AUDIT44.json")
    need(ref["sha256"] == BATCH_PIN and audit["status"] == "READ_ONLY_B_REUSE_44_2010", "EXACT_B_BATCH_INPUT")
    rows = {item["native"]: item for item in audit["ready_for_b"] if item["native"] not in PILOTS}
    need(len(rows) == 30, "EXPECTED_30_B_ONLY_CANDIDATES")
    return ref, rows


def guard(annual):
    prepared = {Path(ref["path"]).resolve() for ref in annual["real_prepared_parts"]}
    def audit(event, args):
        need(event not in ("fcntl.flock", "fcntl.lockf", "socket.connect", "subprocess.Popen"), "B_PILOT_READ_ONLY")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            flags = args[2] if len(args) == 3 else 0
            need(not (flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)), "B_PILOT_NO_WRITES")
            need(path not in prepared and path.name not in ("v12-heavy.lock", "export.lock")
                 and "/parts/" not in str(path) and not path.name.endswith(".csv.gz"), "B_PILOT_NO_ORIGINAL_QUOTE_INPUT_OR_LOCK")
    sys.addaudithook(audit)


def run(native, *, batch=False):
    _, prep, annual, samples = read_sides()
    frozen = [row for row in samples if row["key"][1] == f"SHARADAR:{native}"]
    source = prep["source_map"][str(native)]
    old = readiness(source, annual["native_schedule"][str(native)], frozen)
    prior = batch_scope()[1][native] if batch else None
    need(not batch or prior == old, "SEALED_A_PHASES_OR_OUTPUT_CHANGED")
    want_keys, want_samples = (prior["committed_keys"], prior["frozen_b_samples"]) if prior else PILOTS[native]
    need(old["status"] == "READY_FOR_ORIGINAL_B_ONLY" and (old["committed_keys"], len(frozen)) == (want_keys, want_samples),
         "B_PILOT_EXACT_EXISTING_COMPLETE_OUTPUT")
    guard(annual)
    where = next(Path(r["path"]).parent for r in prep["code_pins"] if r["path"].endswith("price265_full_native_adapter_v1/entry.py"))
    wire = where.parents[1] / "tech265_capacity_checkpoint_wire_v2"
    sys.path[:0] = [str(where), str(wire)]
    import entry
    from wire_book import WireBook
    entry_ref = next(r for r in prep["code_pins"] if r["path"] == str(where / "entry.py"))
    code = Path(entry_ref["path"]).read_text()
    import hashlib
    need(hashlib.sha256(code.encode()).hexdigest() == entry_ref["sha256"], "FROZEN_B_SOURCE_CHANGED")
    check_source = ast.get_source_segment(code, next(node for node in ast.parse(code).body
        if isinstance(node, ast.FunctionDef) and node.name == "check_product"))
    only = "    wanted=16 if len(targets)==1 else 56"
    need(check_source.count(only) == 1, "ONLY_ORIGINAL_SAMPLE_MEMBERSHIP_BINDING_CHANGE")
    patched = check_source.replace(only,
        "    need(samples.keys()==FROZEN_SAMPLE_KEYS, 'EXACT_SINGLE_MEMBER_FIXED_SAMPLE_COORDINATES')\n"
        "    wanted=len(FROZEN_SAMPLE_KEYS)")
    namespace = vars(entry) | {"Book": WireBook, "FROZEN_SAMPLE_KEYS": {tuple(x["key"]) for x in frozen}}
    exec(compile(patched, str(where / "entry.py"), "exec"), namespace)
    begin = time.monotonic()
    base, request, spec, _, _, oracle, stc, _, checker, targets = entry.basis()
    need(targets[native] == source["dates"], "ORIGINAL_FROZEN_CALENDAR_CHANGED")
    request = request | {"target_sha256": source["expected_binding"]["schedule"], "chunk_days": 4}
    result = namespace["check_product"](base, request, spec, oracle, stc, checker, {native: targets[native]}, Path(old["root"]))
    need(result == {"structure": {"mode": "full", "checked": want_keys, "expected": want_keys, "differences": 0},
                    "numeric": {"mode": "prespecified_sample", "checked": want_samples, "expected": want_samples,
                                "differences": 0}}, "ORIGINAL_PROJECTED_FULL_B_FAILED")
    exact(old["ready"])
    exact(old["native_ready"])
    return {"status": "PRIVATE_ORIGINAL_B_READBACK_PASSED", "native": native, "result": result,
            "scope_ready": old["ready"], "original_b_source": entry_ref,
            "elapsed_seconds": time.monotonic() - begin, "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "formula_calls": 0, "opened_original_quote_parts": 0, "production_lock_opened": False,
            "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--sealed-batch":
        native = int(sys.argv[2])
        need(native in batch_scope()[1], "EXACT_B_BATCH_NATIVE_ID")
        result = run(native, batch=True)
    else:
        need(len(sys.argv) == 2 and int(sys.argv[1]) in PILOTS, "ONLY_TWO_BOUNDED_READ_ONLY_PILOTS")
        result = run(int(sys.argv[1]))
    print(json.dumps(result, ensure_ascii=False, indent=2))
