"""Verify the v1 sidecar with exactly the six previously measured committed C140 blocks."""
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import sidecar as S

PRIOR = HERE.parent / "RELEASE.json"
PRIOR_SHA = "d98da899595ee88cf75aa91a48f74faf839557daba7b15a090a31d3db8774746"
BENCH = HERE.parent / "bench.py"
BENCH_SHA = "91caf6e3f6453927fd12ebfa497477df49750506077313760c91b604877865c2"


def write(path, value):
    with path.open("xb") as out:
        out.write(S._R.wire(value))
    return S.pin(path)


def now():
    return datetime.now(timezone.utc).isoformat()


def bench():
    spec = spec_from_file_location("_approved_old_c140_bench_setup", BENCH)
    module = module_from_spec(spec)
    S.sealed_source(BENCH, BENCH_SHA)
    spec.loader.exec_module(module)
    return module


def workspace(label, root):
    path = root / label
    path.mkdir()
    return path


def raises(reason, operation):
    try:
        operation()
    except (ValueError, OSError) as exc:
        assert str(exc) == reason, (reason, str(exc))
        return str(exc)
    raise AssertionError(reason)


def rows_digest(codec):
    h = sha256()

    def add(row):
        h.update(codec.fiscal.line(row))

    return h, add


def native_scope(case, verified, catalog, namespace):
    return S.Scope(owner=Path(verified["window"]["path"]).parent, native=case["native"], year=str(case["calendar_year"]),
                   namespace=namespace, profile=case["original_numeric_profile"], binding=verified["binding"],
                   window=verified["window"], catalog=frozenset(catalog))


def checks(root, h, b, codec, book_factory, compact, catalog, inputs):
    previous_ref = S.pin(PRIOR)
    assert previous_ref["sha256"] == PRIOR_SHA
    previous = S.load(previous_ref)
    report = []
    selected = None
    for namespace, case in enumerate(inputs, 1):
        meta = next(row for row in previous["cases"] if row["security_year"].startswith(str(case["native"]) + "/"))
        prior_attestation = meta["source_proof"]
        verified = S.load(prior_attestation)
        refs, commits, live_case = b.accepted_case(case, h)
        assert verified["ordered_commits"] == refs[:2] and verified["held_out_commit"] == refs[2]
        assert verified["original_b"] == live_case["original_b"]
        scope = native_scope(case, verified, catalog, namespace)
        authority = S.authority_document(scope, verified, prior_attestation, previous["actual_wait"], previous_ref)
        area = workspace(f'{scope.native}-original', root)
        file = area / "REPLAY_AUTHORITY_V1.json"
        staged = area / ".authority-v1-pending-killed-before-publish"
        argument = [sys.executable, "-I", "-B", "-c",
            "import os,pathlib,signal,sys; p=pathlib.Path(sys.argv[1]); "
            "f=p.open('xb'); f.write(sys.stdin.buffer.read()); f.flush(); os.fsync(f.fileno()); f.close(); "
            "os.kill(os.getpid(), signal.SIGKILL)", str(staged)]
        with subprocess.Popen(argument, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as interrupted:
            killed_out, killed_err = interrupted.communicate(S._R.wire(authority), timeout=6)
        assert interrupted.returncode == -9 and not killed_out and not killed_err and staged.is_file()
        abandoned = {"actual_exit": interrupted.returncode, "pid": interrupted.pid, "persisted_draft": S.pin(staged)}
        provisional = S.ref_for(file, S._R.wire(authority))
        missing = S.Dispatch(scope=scope, authority=provisional, original_reader=compact.read_committed)
        first = refs[0]
        window = codec.Window(codec.table_from_pin(scope.window, "window", 16 << 20))
        direct = book_factory(codec)
        fallback_keys, fallback_states = missing(codec, commits[0], Path(first["path"]).parent, direct, window, absorb=True)
        assert len(fallback_keys) == commits[0]["keys"] and fallback_states == commits[0]["states"]
        assert missing.events[-1]["decision"] == "ORIGINAL_SEMANTIC_READBACK_UNATTESTED_BLOCK" and not file.exists()

        proof = S.publish(file, authority)
        assert proof == provisional and S.publish(file, authority) == proof and staged.is_file()
        refusal = raises("PRESERVE_DIFFERENT_EXISTING_AUTHORITY", lambda: S.publish(file, authority | {"credit": 1}))
        refusal_scope = raises("SIDE_CAR_CANNOT_CROSS_SCOPE_NAMESPACE_OR_CREDIT",
                               lambda: S.Dispatch(scope=replace(scope, namespace=3 - namespace),
                                                  authority=proof, original_reader=compact.read_committed))
        raises("UNBOUND_LEGACY_NAMESPACE_OR_PROFILE", lambda: S.authority_document(
            replace(scope, namespace=3 - namespace), verified, prior_attestation, previous["actual_wait"], previous_ref))
        rejected_credit_path = workspace(f'{scope.native}-wrong-credit', root) / "REPLAY_AUTHORITY_V1.json"
        wrong_credit = write(rejected_credit_path, authority | {"credit": commits[0]["keys"]})
        refusal_credit = raises("SIDE_CAR_SCHEMA_OR_CREDIT_REFUSED", lambda: S.Dispatch(
            scope=scope, authority=wrong_credit, original_reader=compact.read_committed))
        missing_wrong_custody = raises("ATTESTATION_NOT_PRODUCED_BY_THE_SEALED_ORIGINAL_READBACK",
            lambda: S.check_custody(refs[0], previous["actual_wait"], previous_ref))

        exact_prefix = []
        normal = book_factory(codec)
        for ref, commit in zip(refs[:2], commits[:2], strict=True):
            exact_prefix.append(compact.read_committed(codec, commit, Path(ref["path"]).parent, normal, window, absorb=True))
        replay = S.Dispatch(scope=scope, authority=proof, original_reader=compact.read_committed)
        resumed = book_factory(codec)
        outsider = S.Dispatch(scope=scope, authority=proof, original_reader=compact.read_committed)
        raises("SIDE_CAR_BLOCK_ORDER_OR_OWNER_REFUSED", lambda: outsider(
            codec, commits[1], Path(refs[1]["path"]).parent, book_factory(codec), window, absorb=True))
        for ref, commit, expected in zip(refs[:2], commits[:2], exact_prefix, strict=True):
            assert replay(codec, commit, Path(ref["path"]).parent, resumed, window, absorb=True) == expected
        assert (normal.items, normal.pending, normal.groups) == (resumed.items, resumed.pending, resumed.groups)

        # A fresh process/session can land the same existing prefix with a new original Book.
        resumed_again = S.Dispatch(scope=scope, authority=proof, original_reader=compact.read_committed)
        new_book = book_factory(codec)
        for ref, commit, expected in zip(refs[:2], commits[:2], exact_prefix, strict=True):
            assert resumed_again(codec, commit, Path(ref["path"]).parent, new_book, window, absorb=True) == expected
        assert resumed_again.events == replay.events
        assert S.pin(file) == proof

        # The API for a row visitor must stay on the original path even if old
        # proof is present. Re-run on a separate Book to preserve exact order.
        visitor_book = book_factory(codec)
        visitor = S.Dispatch(scope=scope, authority=proof, original_reader=compact.read_committed)
        fingerprint, observe = rows_digest(codec)
        for ref, commit in zip(refs[:2], commits[:2], strict=True):
            visitor(codec, commit, Path(ref["path"]).parent, visitor_book, window, absorb=True, visit=observe)
        assert fingerprint.hexdigest() == verified["original_prefix_wire_sha256"]
        assert all(r["decision"] == "ORIGINAL_NEW_BLOCK_OR_ROW_VISITOR" for r in visitor.events)

        # Treat the third previously accepted block as the next untouched block.
        # Use the original reader to supply canonical rows without redoing factor math.
        third = commits[2]
        physical = Path(refs[2]["path"]).parent
        rows = []
        source_book = book_factory(codec)
        for ref, commit in zip(refs[:2], commits[:2], strict=True):
            compact.read_committed(codec, commit, Path(ref["path"]).parent, source_book, window, absorb=True)
        measured = compact.read_committed(codec, third, physical, source_book, window, absorb=True, visit=rows.append)
        encoded, canonical = codec.encode(rows, window)
        assert canonical == third["canonical"]
        base_tables = normal.pack(dict(encoded))
        new_tables = resumed.pack(dict(encoded))
        assert base_tables.keys() == new_tables.keys() == third["tables"].keys()
        import pyarrow.parquet as pq
        for key, base_table in base_tables.items():
            with pq.ParquetFile(str(physical / (key + ".parquet")), pre_buffer=False) as source:
                truth = source.read(use_threads=False)
            assert base_table.equals(new_tables[key]) and base_table.equals(truth), (scope.native, key)
        # Model the original A post-write check: the candidate never absorbs here.
        out_hash, next_rows = rows_digest(codec)
        boundary = replay(codec, third, physical, resumed, window, absorb=False, visit=next_rows)
        assert boundary == measured and out_hash.hexdigest() == third["canonical"]
        assert replay.events[-1]["decision"] == "ORIGINAL_NEW_BLOCK_OR_ROW_VISITOR"
        assert S.pin(file) == proof
        report.append({"native":scope.native, "year":scope.year, "namespace": namespace, "authority": proof,
                       "missing_proof_used_original": True, "atomic_republish_same": True, "mutation_refused": refusal,
                       "foreign_scope_refused": refusal_scope, "false_credit_refused": refusal_credit,
                       "actual_kill_before_atomic_publish": abandoned,
                       "unrelated_supervisor_refused": missing_wrong_custody, "restart_replays_same_bytes": True,
                       "keys_replayed": sum(len(row[0]) for row in exact_prefix),
                       "original_prefix_visitor_digest": fingerprint.hexdigest(),
                       "next_existing_block_original_reader": refs[2], "next_keys": third["keys"],
                       "next_block_all_original_Arrow_tables_exact": True, "next_original_wire_sha256": out_hash.hexdigest(),
                       "path_decisions": replay.events, "formal_credit": 0})
        if selected is None:
            selected = scope, refs[0], commits[0], verified
    return report, selected


def private_copy(guard, source, target, expected_ref):
    target.parent.mkdir(parents=True, exist_ok=True)
    guard.exact.add(source)
    guard.exact.add(target)
    with source.open("rb") as inp, target.open("xb") as out:
        shutil.copyfileobj(inp, out)
    raw = target.read_bytes()
    pin = S.ref_for(target, raw)
    assert pin["sha256"] == expected_ref["sha256"] and pin["bytes"] == expected_ref["bytes"]
    return pin


def run_fault(root, guard, selected, codec, book_factory, compact):
    old, ref, commit, verified = selected
    isolated = workspace("same-length-fault", root)
    owner = isolated / str(old.native)
    window_ref = private_copy(guard, Path(old.window["path"]), owner / "coordinate_window.parquet", old.window)
    folder = owner / Path(ref["path"]).parent.name
    tables = {key: private_copy(guard, Path(pin["path"]), folder / f"{key}.parquet", pin)
              for key, pin in commit["tables"].items()}
    copied = commit | {"window": window_ref, "tables": tables}
    copied_ref = write(folder / "COMMIT.json", copied)
    scope = replace(old, owner=owner, window=window_ref)
    work = write(isolated / "WITNESS_REQUEST.json", {"scope": scope.document(), "catalog": sorted(scope.catalog), "commits": [copied_ref]})
    argv = [sys.executable, "-I", "-B", str(HERE / "verify_private.py"), "__witness", str(work["path"]), work["sha256"]]
    stdout = isolated / "witness.stdout.json"
    stderr = isolated / "witness.stderr.log"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(argv, stdout=out, stderr=err) as child:
        launch = write(isolated / "WITNESS_LAUNCH.json", {"source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid, "argv": argv, "at": now()})
        actual = child.wait(timeout=20)
    assert actual == 0 and not stderr.read_bytes(), stderr.read_text()
    envelope = json.loads(stdout.read_bytes())
    assert envelope["pid"] == child.pid
    checked = envelope["attestation"]
    wait = write(isolated / "WITNESS_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": child.pid, "native_exit": actual,
                                               "launch": launch, "stdout": S.pin(stdout), "stderr": S.pin(stderr), "at": now()})
    custody = write(isolated / "WITNESS_CUSTODY.json", {"status": "ORIGINAL_C140_PREFIX_READBACK_CUSTODY_V1",
                                                      "attestation": checked, "wait": wait, "formal_credit": 0})
    proof = S.publish(isolated / "REPLAY_AUTHORITY_V1.json", S.authority_document(scope, S.load(checked), checked, wait, custody))
    # Mutate a byte in the private copy without changing size or stored COMMIT.
    fact = folder / "facts.parquet"
    old_bytes = fact.read_bytes()
    mutated = old_bytes[:-1] + bytes([old_bytes[-1] ^ 1])
    fact.write_bytes(mutated)
    assert fact.stat().st_size == tables["facts"]["bytes"] and S.pin(folder / "COMMIT.json") == copied_ref
    dispatch = S.Dispatch(scope=scope, authority=proof, original_reader=compact.read_committed)
    window = codec.Window(codec.table_from_pin(scope.window, "window", 16 << 20))
    empty = book_factory(codec)
    bad = raises("EXACT_COMMITTED_MEMBER_SHA", lambda: dispatch(codec, copied, folder, empty, window, absorb=True))
    assert not empty.items and not empty.pending and not empty.groups
    fallback = S.Dispatch(scope=scope, authority=None, original_reader=compact.read_committed)
    bad_through_native = raises("COMPACT_MEMBER_PIN", lambda: fallback(codec, copied, folder, book_factory(codec), window, absorb=True))
    assert S.pin(Path(ref["path"])) == ref and sha256(Path(commit["tables"]["facts"]["path"]).read_bytes()).hexdigest() == commit["tables"]["facts"]["sha256"]
    return {"supervised_original_witness": wait, "custody": custody, "authority": proof,
            "same_length_real_member_copy": tables["facts"]["bytes"], "rejection_fast": bad,
            "rejection_without_authority_in_original_reader": bad_through_native,
            "original_inputs_unmodified": True, "failed_block_did_not_mutate_book": True}


def witness(path, checksum):
    assert path.name == "WITNESS_REQUEST.json" and path.parent.name == "same-length-fault"
    assert path.is_relative_to(HERE) and path.parent.parent.name.startswith("private-v1-")
    ref = S.pin(path)
    assert ref["sha256"] == checksum
    request = S.load(ref)
    data = request["scope"]
    scope = S.Scope(owner=Path(data["owner"]), native=data["native"], year=data["year"], namespace=data["namespace"],
                    profile=data["profile"], binding=data["binding"], window=data["window"],
                    catalog=frozenset(tuple(row) for row in request["catalog"]))
    assert scope.owner.parent == path.parent and scope.document() == data
    b = bench()
    guard = b.LocalOutputGuard(path.parent)
    for r in request["commits"]:
        guard.exact.update(Path(t["path"]) for t in S.load(r)["tables"].values())
    guard.exact.add(Path(scope.window["path"]))
    sys.addaudithook(guard.audit)
    codec, book_factory, compact, _, _ = b.setup()
    checked = S.collect_original_witness(scope, request["commits"], codec, book_factory, compact.read_committed)
    result = write(path.parent / "ORIGINAL_WITNESS.json", checked)
    print(json.dumps({"status": "PASS_ORIGINAL_C140_PREFIX_FULL_READBACK", "attestation": result,
                      "pid": __import__("os").getpid(), "formal_credit": 0}))


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    root = Path(tempfile.mkdtemp(prefix="private-v1-", dir=HERE))
    b = bench()
    guard = b.LocalOutputGuard(root)
    sys.addaudithook(guard.audit)
    codec, book_factory, compact, catalog, pins = b.setup()
    cases = b.doc(b.SCOPE)["cases"]
    results, selected = checks(root, guard, b, codec, book_factory, compact, catalog, cases)
    fault = run_fault(root, guard, selected, codec, book_factory, compact)
    import annual
    adapter = S.contextual_run(annual.run, selected[0], None, [])
    rejected = raises("RUNTIME_REQUEST_DOES_NOT_MATCH_INDEPENDENTLY_APPROVED_SCOPE", lambda: adapter(
        {"mode": "other", "input_manifest_sha256": "0" * 64, "target_sha256": "0" * 64, "chunk_days": 4},
        selected[0].owner.parent, appointments=[], targets={selected[0].native: ["2010-01-04"]}))
    result = write(root / "VERIFICATION.json", {"status": "PASS_V1_ORIGINAL_RESTART_AND_NEXT_BLOCK", "cases": results,
        "fault": fault, "exact_annual_adapter_wrong_runtime_request_rejected": rejected,
        "sandbox": str(root), "cases_already_original_A_B_accepted": [c["native"] for c in cases],
        "market_payload_opens": 0, "production_lock_opened": False, "formula_calls": 0, "formal_credit": 0, "pins": pins})
    print(result["path"])


if __name__ == "__main__":
    if sys.argv[1:2] == ["__witness"]:
        witness(Path(sys.argv[2]), sys.argv[3])
    else:
        main()
