"""Reverify a frozen MONTH61 bucket-year and rehearse its original posting flow."""
from collections import Counter
from copy import deepcopy
from hashlib import sha256
import gzip
from importlib.util import module_from_spec, spec_from_file_location
import json
import math
from pathlib import Path
import struct
import sys
from tempfile import mkdtemp

import pyarrow.parquet as pq

WORK = Path(__file__).resolve().parent
ROOT = WORK.parents[4]
MONTHLY = WORK.parents[1] / "monthly/wave2"
MODERATOR = WORK.parents[1] / "wave2_first_two_moderator_acceptance.json"
GOAL = ROOT / "因子研究与量化选股/Goal接手推进_2026-12-03"
NORMAL = GOAL / "month61_native_posting_v3/post.py"
SCOPE = "month61.34.2025"
BASE = MONTHLY / SCOPE
A = MONTHLY / f"{SCOPE}.A"
PRODUCTION = BASE / "runs" / SCOPE
B_CHECK = BASE / "native_state/attempts" / SCOPE / "check-001"
STATES = ("FINITE", "SOURCE_NULL", "HELD")
TOLERANCE = {"abs": 1e-12, "rel": 1e-10}
spec = spec_from_file_location("_wave4_original_monthly_post", NORMAL)
post = module_from_spec(spec)
sys.modules[spec.name] = post
spec.loader.exec_module(post)
V, S, L = post.v, post.S, post.v.L
PYTHON = ROOT / ".venv-qlib/bin/python"
sys.path.insert(0, str(S.PIPE / "scheduler_v2"))


def doc(path):
    return json.loads(path.read_bytes())


def pin(path):
    assert path == PYTHON or path.resolve() == path, path
    return post.pin(path)


def checked(ref):
    path = Path(ref["path"])
    got = pin(path)
    assert all(got[key] == ref[key] for key in ref), path
    return path


def key_digest(keys):
    raw = json.dumps(sorted(keys), ensure_ascii=False, sort_keys=True,
                     separators=(",", ":"), allow_nan=False).encode()
    return sha256(raw).hexdigest()


def native(path, command, want_exit, lane, pins):
    record = doc(path)
    refs = record["proofs"]
    assert set(refs) == {"worker_launched", "adapter_launched", "worker_completed"}
    assert record["phase"] == lane and record["attempt"] == 1 and record["sqlite_written"] is False
    assert record["reconciled_orphan"] is False
    assert record["supervisor_exit"] == record["native_exit"] == want_exit
    phases = {}
    for name, ref in refs.items():
        assert Path(ref["path"]) == path.parent / f"{name}.json"
        phases[name] = doc(checked(ref))
        pins.append(ref)
    from contracts import digest
    argv = digest(command)
    launch, adapter, done = [phases[n] for n in ("worker_launched", "adapter_launched", "worker_completed")]
    for key in ("claim_token", "pgid", "pid", "start_identity", "argv_sha256"):
        assert launch[key] == adapter[key] == done[key]
    assert launch["argv_sha256"] == argv and launch["claim_token"] == record["claim_token"]
    assert launch["pgid"] == launch["pid"] == record["supervisor_pid"] == record["supervisor_pgid"]
    assert launch["start_identity"] == record["supervisor_start_identity"]
    assert adapter["adapter_start_identity"] == record["adapter_start_identity"]
    assert done["adapter_pid"] == adapter["adapter_pid"] == record["pid"] == record["adapter_pid"]
    assert done["native_exit"] == want_exit
    if want_exit == 0:
        assert record["reason"] is None
    p = pin(path)
    pins.append(p)
    return dict(exit=p, adapter_pid=record["adapter_pid"], supervisor_pid=record["supervisor_pid"],
                argv=command, argv_sha256=argv, native_exit=want_exit)


def native_proofs(node, pins):
    state = BASE / "native_state/attempts" / SCOPE
    proofs = {lane: native(state / f"{lane}-001/exit.json", node["task"][command],
                           0, lane, pins)
              for lane, command in (("compute", "command"), ("check", "check_command"))}
    python = node["task"]["command"][0]
    prefix = [python, "-B", "-u"]
    for lane, label, expected in (("input", "input", 0), ("expected", "expected", 0),
                                  ("readback", "readback", 0), ("compare", "first_compare", 1)):
        source = A / lane / "state/attempts" / SCOPE / "compute-001/exit.json"
        proofs[label] = native(source, [*prefix, str(MONTHLY / "supplement.py"), "child", lane],
                               expected, "compute", pins)
    source = A / "compare-002/state/attempts" / SCOPE / "compute-001/exit.json"
    proofs["retry_compare"] = native(source, [*prefix, str(MONTHLY / "retry_compare.py"), "child"],
                                     0, "compute", pins)
    first = Path(proofs["first_compare"]["exit"]["path"]).with_name("worker.log")
    assert "ModuleNotFoundError: No module named 'annual'" in first.read_text()
    pins.append(pin(first))
    return proofs


def produced_data(ready, plan, pins):
    exact = plan["exact_scope"]
    expected = {(period, native_id, source, "raw")
                for period, ids in exact["membership"].items()
                for native_id in ids for source in exact["source_ids"]}
    assert len(expected) == 21289 and len(exact["source_ids"]) == 61
    assert key_digest(expected) == exact["canonical_keys_sha256"]
    parts = {f"{half}_{row['sequence']:02d}": row
             for half, piece in plan["phase_keys"].items() for row in piece["microbatches"]}
    output = {}
    states = Counter()
    seen = set()
    artifacts = []
    for ref in ready["commits"]:
        path = checked(ref)
        commit = doc(path)
        part = commit["part"]
        assert path == PRODUCTION / "baseline" / part / "commit.json"
        assert part in parts and part not in seen
        seen.add(part)
        members = commit["files"]
        assert set(members) == {"atoms", "derived", "dictionaries", "facts", "graphs", "paths", "states"}
        artifacts.append(ref)
        for file in [*members.values(), *commit["coordinate_pins"]]:
            checked(file)
            artifacts.append(file)
        decoded = pq.read_table(members["dictionaries"]["path"], filters=[("family", "=", "source")])
        sources = {x["index"]: json.loads(x["bytes"]) for x in decoded.to_pylist()}
        physical = pq.read_table(members["facts"]["path"],
                                 columns=["period", "native", "source", "state", "raw_bits"])
        local = {}
        for row in physical.to_pylist():
            entry = sources[row["source"]]
            k = (str(row["period"]), row["native"], entry["source_id"], entry["component_id"])
            assert k not in local and k not in output and k in expected
            state = STATES[row["state"]]
            bits = row["raw_bits"]
            assert (state == "FINITE") == (bits is not None)
            local[k] = state, bits
        assert len(local) == parts[part]["keys"] == commit["keys"]
        assert key_digest(local) == parts[part]["expected_canonical_key_sha256"] == commit["key_sha256"]
        counts = Counter(v[0] for v in local.values())
        assert counts == commit["states"]
        output.update(local)
        states.update(counts)
    assert seen == set(parts) and len(seen) == 12
    assert output.keys() == expected and key_digest(output) == exact["canonical_keys_sha256"]
    pins.extend(artifacts)
    unique_refs = {ref["path"]: ref for ref in artifacts}
    return output, dict(parts=len(seen), file_references=len(artifacts), unique_file_paths=len(unique_refs),
                        full_keys=len(output), key_sha256=key_digest(output), states=dict(states),
                        eligible_security_months=exact["eligible_security_months"])


def selected_sample(name, scope, readset, actual, pins):
    assert readset["fixed_tolerance"] == TOLERANCE
    ref, = [p for p in readset["expected_files"] if Path(p["path"]).name == "expected_rows.jsonl.gz"]
    sample = {}
    with gzip.open(checked(ref), "rt", encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line)
            key = tuple(row["key"])
            if name == "B" and not key[0].startswith("2025"):
                continue
            assert key in scope and key not in sample
            sample[key] = row
    assert sample.keys() == scope
    counts = Counter()
    exact = 0
    max_error = 0.0
    for key in scope:
        expected = sample[key]
        state, bits = actual[key]
        assert expected["state"] == state
        counts[state] += 1
        if state == "FINITE":
            value = struct.unpack(">d", struct.pack(">Q", bits))[0]
            wanted = expected["raw_value"]
            assert math.isfinite(value) and math.isfinite(wanted)
            assert struct.pack(">d", wanted).hex() == expected["raw_float64_bits"]
            error = abs(value - wanted)
            assert error <= TOLERANCE["abs"] + TOLERANCE["rel"] * abs(wanted)
            max_error = max(max_error, error)
            exact += f"{bits:016x}" == expected["raw_float64_bits"]
        else:
            assert expected["raw_value"] is expected["raw_float64_bits"] is None
    pins.append(ref)
    return dict(keys=len(scope), sha256=key_digest(scope), states=dict(counts), exact_finite_bits=exact,
                max_abs_error=max_error, differences=0)


def evidence():
    wave2 = doc(MONTHLY / "RESULT.json")
    root_witness = next(item for item in doc(MODERATOR)["scopes"] if item["scope"] == SCOPE)
    assert wave2["scope"] == SCOPE and wave2["status"] == "PASS"
    assert (root_witness["structural_keys"], root_witness["prespecified_value_or_state_checks"]) == (21289, 2135)
    pins = [pin(p) for p in (NORMAL, Path(V.__file__), Path(S.__file__), Path(L.__file__),
                            MONTHLY / "RESULT.json", MODERATOR)]
    inventory, ip = S.doc(S.INVENTORY, S.INV_SHA)
    axis = {(r["bucket"], r["year"]): r for r in inventory["rows"]}
    axis_row = axis[34, 2025]
    normal = post.verify(BASE, SCOPE, axis)
    assert (normal["formal_keys"], normal["independent_samples"]) == (21289, 1464)
    pins.append(ip)
    pins.extend(normal[k] for k in ("acceptance", "receipt"))
    node_path = BASE / f"{SCOPE}.native_plan.json"
    node = doc(node_path)
    pins.append(pin(node_path))
    for ref in node["code_pins"] + node["task"]["inputs"]:
        checked(ref)
        pins.append(ref)
    original_ref = node["isolated_binding"]["frozen_original_node"]
    original = doc(checked(original_ref))
    pins.append(original_ref)
    for k in ("execution_scope", "work_resource", "check_resource"):
        assert original[k] == node[k]
    assert original["task"]["inputs"] == node["task"]["inputs"]

    proof = native_proofs(node, pins)
    b_record = doc(checked(normal["receipt"]))
    for ref in b_record["observed"]["pins"] + b_record["artifacts"]:
        checked(ref)
        pins.append(ref)
    b_metadata = wave2["business_evidence"]
    ready_path = checked(b_metadata["production_ready"])
    ready = doc(ready_path)
    plan = doc(checked(ready["plan"]))
    assert ready["input_io"]["pid"] == proof["compute"]["adapter_pid"]
    assert ready["scope"] == SCOPE and ready["key_count"] == 21289
    assert b_record["task_identity"] == node["identity"] == ready["task_identity"]
    pins.extend((b_metadata["production_ready"], ready["plan"]))
    actual, structure = produced_data(ready, plan, pins)
    assert structure["key_sha256"] == axis_row["full_key_sha256"]
    assert all(key[1] % 64 == 34 for key in actual)

    a_proof = b_metadata["A_supplement"]
    a_readset = doc(checked(a_proof["readset"]))
    a_expected = doc(checked(a_proof["expectation"]))
    supplement_plan = doc(checked(a_expected["selection"]))
    a_scope = {tuple(key) for key in supplement_plan["keys"]}
    full = plan["exact_scope"]
    prespecified_a = {(month, security, source, "raw")
                     for month, securities in plan["independent_sample"]["by_month"].items()
                     for security in securities for source in full["source_ids"]}
    b_source = supplement_plan["original_B_scope_preserved"]
    b_scope = {tuple(key) for key in doc(checked(b_source))["years"]["2025"]["sample"]}
    assert (len(prespecified_a), len(b_scope), len(a_scope), len(prespecified_a | b_scope)) == (1525, 1464, 671, 2135)
    assert a_scope == prespecified_a - b_scope and not a_scope & b_scope
    b_path = B_CHECK / "month61_readset.json"
    assert pin(b_path)["sha256"] == b_record["scope"]["readset_sha256"]
    result = {}
    for label, scope, readset, expected_report, exit_proof, result_ref in (
        ("B", b_scope, doc(b_path), b_metadata["B_observation"], proof["check"], b_metadata["B_report"]),
        ("A_supplement", a_scope, a_readset, a_proof["summary"], proof["retry_compare"], a_proof["result"]),
    ):
        case = selected_sample(label, scope, readset, actual, pins)
        report = doc(checked(result_ref))
        assert report["pid"] == exit_proof["adapter_pid"]
        assert report["status"] == "PASS_A97_SCOPED_ANNUAL_RESULT"
        assert report["years"]["2025"] == expected_report
        assert case["states"] == expected_report["sample_states"] and case["max_abs_error"] == expected_report["max_abs_error"]
        assert expected_report["differences"] == {"sample": 0, "structure": 0}
        assert expected_report["sample_keys"] == case["keys"]
        member, = readset["years"]
        assert member["year"] == 2025 and member["bucket"] == 34
        assert member["result_ready"] == b_metadata["production_ready"]
        result[label] = case
        pins.append(result_ref)
    assert result["B"]["sha256"] == axis_row["source_expectation_keys_sha256"]
    pins.extend((a_proof["readset"], a_proof["expectation"], a_expected["selection"], b_source, pin(b_path)))
    for key in ("oracle", "readback"):
        checked(a_expected[key])
        pins.append(a_expected[key])
    coverage = dict(B=result["B"], A_supplement=result["A_supplement"], unique_samples=2135,
                    union_sha256=key_digest(b_scope | a_scope), all_keys_independent_arithmetic=False)
    all_pins = {r["path"]: pin(checked(r)) for r in pins}
    return normal, proof, structure, coverage, all_pins


def run_transaction(destination, record):
    ctl, work = destination / "ledger_copy", destination / "journal_copy"
    ctl.mkdir()
    initial = S.snapshot(S.CTL)
    fiscal_index = json.loads(initial["raw"][L.INDEX])
    assert "fiscal162.201708.201709" in fiscal_index["pairs"]
    for name in L.NAMES:
        (ctl / name).write_bytes(initial["raw"][name])
    events = [json.loads(line) for line in initial["raw"][L.EVENTS].splitlines()]
    assert all(SCOPE not in (row.get("slots") or ()) and row.get("task_id") != SCOPE
               and row.get("bucket_year") not in ("34_2025", "34.2025") for row in events)
    old = json.loads(initial["raw"][L.PROGRESS])
    axis = old[S.AXIS]
    assert (axis["accepted_bucket_years"], axis["accepted_keys"]) == (640, 18483183)
    dry_added, _ = V.changes(S.CTL, initial, [record])
    assert dry_added == [SCOPE]

    def interrupt(name):
        if name == L.PROGRESS:
            raise ValueError("TEST_INTERRUPT_AFTER_MONTH61_EVENT")
    try:
        V.publish(ctl, [record], work=work, hook=interrupt)
    except ValueError as exc:
        assert str(exc) == "TEST_INTERRUPT_AFTER_MONTH61_EVENT"
    else:
        raise AssertionError("Test did not interrupt")
    assert (work / "active.json").is_file()
    assert (ctl / L.EVENTS).read_bytes().startswith(initial["raw"][L.EVENTS])
    assert (ctl / L.EVENTS).read_bytes() != initial["raw"][L.EVENTS]
    assert (ctl / L.PROGRESS).read_bytes() == initial["raw"][L.PROGRESS]
    result = V.publish(ctl, [record], work=work)
    assert result["recovered"] == [SCOPE] and result["added"] == []
    stable = S.snapshot(ctl)
    assert V.publish(ctl, [record], work=work)["added"] == []
    assert S.snapshot(ctl) == stable
    assert stable["raw"][L.INDEX] == initial["raw"][L.INDEX] and not (work / "active.json").exists()
    after = json.loads(stable["raw"][L.PROGRESS])
    assert {k: v for k, v in old.items() if k != S.AXIS} == {k: v for k, v in after.items() if k != S.AXIS}
    assert (after[S.AXIS]["accepted_bucket_years"], after[S.AXIS]["accepted_keys"]) == (641, 18504472)
    suffix = stable["raw"][L.EVENTS][len(initial["raw"][L.EVENTS]):].splitlines()
    event, = map(json.loads, suffix)
    assert event["event"] == V.EVENT and event["slots"] == [SCOPE] and event["evidence"] == record
    conflict = deepcopy(record)
    conflict["formal_keys"] += 1
    try:
        V.changes(ctl, stable, [conflict])
    except ValueError as exc:
        assert str(exc) == "ANNUAL_PRIOR_EVIDENCE_DRIFT"
    else:
        raise AssertionError("Conflicting evidence accepted")
    assert S.snapshot(S.CTL) == initial
    return dict(live_written=False, original_posting_rule_eligible=True,
                initial_keys=axis["accepted_keys"], initial_bucket_years=axis["accepted_bucket_years"],
                projected_keys=18504472, projected_bucket_years=641,
                fiscal_index_bytes_equal=True, other_progress_axes_equal=True,
                interrupted_after_first_monthly_replace=True, original_journal_recovered=True,
                replay_new_keys=0, conflicting_replay_rejected=True,
                before_sha256={n: L.sha(raw) for n, raw in initial["raw"].items()},
                after={n: pin(ctl / n) for n in L.NAMES})


def main():
    assert __debug__ and sys.argv[1:] == ["audit"]
    pa = __import__("pyarrow")
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    destination = Path(mkdtemp(prefix="proof-", dir=WORK))
    record, native_states, structure, samples, pins = evidence()
    posting = run_transaction(destination, record)
    proofs = {
        "scope": SCOPE, "native": native_states, "structure": structure, "samples": samples,
        "transaction": posting, "production_formula_calls_this_audit": 0,
        "full_bucket_year_structure_and_scoped_sample_eligible": True,
        "formal_write": False, "candidate": record, "input_pins": pins,
    }
    for name, value in (("verification.json", proofs), ("candidate_record.json", record)):
        (destination / name).write_bytes(L.wire(value))
    print(json.dumps({"status": "PASS", "file": str(destination / "verification.json"),
                      "keys": structure["full_keys"], "independent_samples": samples["unique_samples"],
                      "original_posting_rule_samples": record["independent_samples"],
                      "projection": [posting["projected_bucket_years"], posting["projected_keys"]]},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
