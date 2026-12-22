"""Reconcile the current daily6 ledger and rehearse only in a private copy."""
import ast
from collections import Counter
from datetime import datetime
from functools import lru_cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory, mkdtemp
from types import FunctionType
from zoneinfo import ZoneInfo

import numpy as np

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
PARALLEL = HERE.parents[1]
PROJECT = HERE.parents[4]
BOARD = PROJECT / "因子研究与量化选股"
GOAL = BOARD / "Goal接手推进_2026-12-03"
PIPE = BOARD / "本地自动流水线_2026-12-03"
FROZEN = GOAL / "other6_full_history_preparation_v1"
CTL = BOARD / "中控/新中控接手_2026-12-01"
AXIS = "OTHER39_daily6_formal_axis_current"
EVENT = "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"
PRIMARY = "other39-daily6.49.2023"
FOLLOW = "other39-daily6.50.2023"
ORIGINAL_POST = GOAL / "other6_full_history_smoke_v1/post.py"
SOURCE_READBACK = PARALLEL / "cross"
SOURCES = {f"FORMULAIC101:{number:03d}" for number in (6, 23, 26, 35, 53, 54)}


def read(path):
    return json.loads(Path(path).read_bytes())


def pin(path):
    path = Path(path)
    with path.open("rb") as stream:
        digest = sha256()
        size = 0
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
            size += len(chunk)
    return dict(path=str(path), bytes=size, sha256=digest.hexdigest())


def match(reference):
    assert pin(reference["path"]) == reference, reference["path"]


@lru_cache(maxsize=None)
def match_static(path, size, digest):
    match(dict(path=path, bytes=size, sha256=digest))


def verify_pins(references):
    for ref in references:
        match_static(ref["path"], ref["bytes"], ref["sha256"])


def write(path, value):
    assert path.resolve().is_relative_to(HERE)
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")


def load(name, path):
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def owned_native(task):
    _, bucket, year = task.split(".")
    return GOAL / f"other6_native_{bucket}_{year}_v1"


def reconcile(raw, legacy):
    full_path = FROZEN / "ALL_SCOPE_READY.json"
    frozen = read(full_path)
    plans = {r["task"]: r for r in frozen["records"]}
    assert len(plans) == len(frozen["records"]) == 64 * 16
    assert set(plans) == {
        f"other39-daily6.{bucket:02d}.{year}" for year in range(2010, 2026) for bucket in range(64)
    }
    allowed = set(plans)
    records = [json.loads(line) for line in raw[legacy.EVENTS].splitlines()]
    other_slot_claims = []
    booked = {}
    for event in records:
        task = event.get("task_id")
        slots = set(event.get("slots") or [])
        if event.get("event") != EVENT:
            if task in allowed or slots & allowed:
                other_slot_claims.append(event.get("event"))
            continue
        assert task in plans and task not in booked and event["slots"] == [task]
        assert event["keys"] == plans[task]["keys"]
        assert event["samples"] == plans[task].get("samples", 72)
        booked[task] = event
    assert not other_slot_claims
    progress = json.loads(raw[legacy.PROGRESS])
    counts = progress[AXIS]
    assert len(booked) == counts["accepted_bucket_years"]
    assert sum(e["keys"] for e in booked.values()) == counts["accepted_keys"]
    assert sum(r["keys"] for r in plans.values()) == counts["planned_keys"] == frozen["keys"]
    assert len(plans) == counts["planned_bucket_years"]
    assert counts["receipt"] == next(reversed(booked.values()))["evidence"]["path"]
    match(next(reversed(booked.values()))["evidence"])
    delta = progress["OTHER39_daily6_CHNR_delta_formal_axis_current"]
    assert delta["accepted_keys"] == 24144 and delta["base_axis_unmodified"] and delta["native"] == 119247
    rows = []
    for task in sorted(plans.keys() - booked.keys(), key=lambda x: (x.split(".")[2], x)):
        plan_row = plans[task]
        directory = FROZEN / task / "execution_v1"
        scope_ref = plan_row["scope"]
        verify_pins([scope_ref])
        scope = read(scope_ref["path"])
        ready = read(directory / "READY.json")
        verify_pins([ready["first_bucket_plan"], ready["sample_plan"], ready["targets"]])
        plan = read(directory / "PLAN.json")
        samples = read(directory / "SAMPLES.json")
        assert plan["scope"]["bucket"] == scope["bucket"] == plan_row["bucket"]
        assert plan["scope"]["year"] == scope["year"] == plan_row["year"]
        assert plan["output_keys"] == ready["full_keys"] == scope["keys"] == plan_row["keys"]
        assert set(r["source_id"] for r in plan["sources"]) == SOURCES
        assert scope["samples"] == samples["samples"] and len({tuple(s["key"]) for s in scope["samples"]}) == 72
        native = owned_native(task)
        row = dict(task=task, year=scope["year"], bucket=scope["bucket"], keys=scope["keys"],
                   frames=plan["exact_candidate_frame_count"], prepared_encoded_cap=plan["prepared_encoded_cap"],
                   plan=ready["first_bucket_plan"], scope=scope_ref, sample_plan=ready["sample_plan"],
                   expected_candidate=(directory / "EXPECTED_CANDIDATE.json").is_file(),
                   output_ready=(native / "outputs/real_first/RESULT_READY.json").is_file(),
                   original_native_state=native.is_dir())
        rows.append(row)
    gap_years = {}
    for year in map(str, range(2010, 2026)):
        selected = [r for r in rows if r["year"] == year]
        accepted = [t for t in booked if t.endswith("." + year)]
        gap_years[year] = dict(accepted_bucket_years=len(accepted), accepted_keys=sum(plans[t]["keys"] for t in accepted),
                              missing_bucket_years=len(selected), missing_keys=sum(r["keys"] for r in selected))
    assert sum(r["keys"] for r in rows) == counts["planned_keys"] - counts["accepted_keys"]
    assert [r["task"] for r in rows if r["output_ready"]] == [PRIMARY]
    assert [r["task"] for r in rows if r["expected_candidate"]] == [PRIMARY]
    return dict(frozen_index=pin(full_path), formal=counts, years=gap_years, missing=rows,
                CHNR_separate_native_delta_keys=delta["accepted_keys"], duplicate_bucket_years=0,
                cross_event_slot_collisions=other_slot_claims,
                nonstandard_output_survey=survey_nonstandard(booked, {r["task"] for r in rows}),
                accepted_84_sample_overlay_scopes=[t for t, e in booked.items() if e["samples"] == 84])


def survey_nonstandard(booked, missing):
    result = subprocess.run(["rg", "--files", "-g", "RESULT_READY.json",
                             "-g", "!**/other6_native_*/**", "-g", "!**/daily6/wave1/**",
                             "-g", "!**/.venv*/**", str(BOARD), str(PARALLEL)],
                            check=True, capture_output=True, text=True)
    files = sorted(result.stdout.splitlines())
    manifests = []
    for name in files:
        path = Path(name)
        body = read(path)
        if "DAILY6" not in str(body.get("version", "")):
            continue
        scope = body["scope"]
        task = f"other39-daily6.{scope['bucket']:02d}.{scope['year']}"
        if body["origin"] != "REAL":
            continue
        if "other6_CHNR_execution" in name:
            status = "CHNR_NATIVE_COMPONENT_ONLY"
        elif task in booked:
            status = "BUCKET_YEAR_ALREADY_BOOKED"
        else:
            raise AssertionError(f"Review additional unbooked real result: {task} {name}")
        manifests.append(dict(task=task, classification=status, keys=body["keys"], ready=pin(path)))
    assert all(m["task"] not in missing for m in manifests if m["classification"] == "BUCKET_YEAR_ALREADY_BOOKED")
    return dict(indexed_manifest_files=len(files), real_daily6_manifests=manifests)


def validate_input(row, hash_cache):
    directory = Path(row["plan"]["path"]).parent
    plan = read(row["plan"]["path"])
    scope = read(row["scope"]["path"])
    ready = read(directory / "READY.json")
    refs = plan["controls"] + list(plan["code"].values()) + list(plan["source_bindings"].values())
    refs += [plan[k] for k in ("calendar", "qual_commit", "qual_index", "qual_npz", "census", "native_index")]
    parts = plan["parts"]
    if hash_cache:
        refs += parts
    verify_pins(refs)
    assert plan["existing_cache_reused"] and plan["projected_raw_archive_bytes"] == 0
    assert plan["qual_npz"] == scope["qualification_array"] and plan["qual_index"] == scope["qualification_index"]
    apps = read(plan["qual_index"]["path"])["appointments"]
    days = [app["observation_session"] for app in apps]
    with np.load(plan["qual_npz"]["path"], allow_pickle=False) as mask:
        natives = mask["native"]
        states = mask["state"]
        assert list(mask["date"]) == [app["decision_session"] for app in apps]
        positions = np.flatnonzero(natives % 64 == row["bucket"])
        date_ix, native_ix = np.nonzero(states[:, positions] == 1)
        coords = sorted((days[d], int(natives[positions[n]])) for d, n in zip(date_ix, native_ix))
    digest = sha256(b"".join((json.dumps(c, separators=(",", ":")) + "\n").encode() for c in coords)).hexdigest()
    targets = read(ready["targets"]["path"])
    from_targets = sorted((day, int(native)) for native, dates in targets["targets"].items() for day in dates)
    assert coords == from_targets and len(coords) == len(set(coords)) == scope["eligible_security_days"]
    assert targets["keys"] == 6 * len(coords) == row["keys"] and digest == scope["target_coordinate_sha256"]
    assert {(s["key"][0], s["key"][1]) for s in scope["samples"]} <= set(coords)
    return dict(verified_references=len({p["path"] for p in refs}),
                verified_prepared_parquet_hashes=len(parts) if hash_cache else 0,
                qualification_coordinates=len(coords), coordinate_sha256=digest,
                planned_source_ids=sorted(SOURCES), frozen_sample_cases=72,
                quote_payload_decoded=False, raw_archive_reads=0)


def recheck_real(row, output):
    old = owned_native(PRIMARY)
    attempt = old / "state/attempts" / PRIMARY
    computation = attempt / "compute-001/exit.json"
    historical_post_inputs = [attempt / "check-001/receipt.json", attempt / "check-001/exit.json",
                              old / "ROOT_ACCEPTANCE.json", old / "POSTED.json"]
    assert all(not p.exists() for p in historical_post_inputs)
    old_check = SOURCE_READBACK / "daily6_49_2023_check.json"
    old_run = read(SOURCE_READBACK / "daily6_49_2023_run.json")
    acceptance_path = PARALLEL / "cross_moderator_acceptance.json"
    acceptance = read(acceptance_path)
    previous_step, = [r for r in read(SOURCE_READBACK / "RESULT.json")["runs"]
                      if "check_daily6.py" in Path(r["argv"][-1]).name]
    verify_pins([previous_step["code"], previous_step["report"], previous_step["stderr"]])
    assert previous_step["exit_code"] == int((SOURCE_READBACK / "daily6_49_2023.exit").read_text()) == 0
    assert acceptance["task_id"] == PRIMARY and acceptance["accepted"] and not acceptance["legacy_formal_posted"]
    assert pin(old_check) == old_run["receipt"] == acceptance["receipt"]
    verify_pins([old_run["historical_release"], *old_run["historical_db_snapshot_inputs"]])
    prior = read(old_check)
    assert prior["observed"] == old_run["observed"]
    verify_pins(prior["observed"]["pins"])
    verify_pins(read(old / "RELEASE.json")["pins"])
    root = read(old / "ORACLE_ROOT_ACCEPTANCE.json")
    verify_pins([root["candidate"], root["projection"], *root["native"]])
    for index in (0, 2):
        launch, terminal = [read(ref["path"]) for ref in root["native"][index:index + 2]]
        assert terminal["native_exit"] == 0 and terminal["reason"] is None
        assert terminal["pid"] == launch["pid"] and terminal["identity"] == launch["identity"]
    computed = read(computation)
    manifest = read(old / "outputs/real_first/RESULT_READY.json")
    assert computed["phase"] == "compute" and computed["reason"] is None
    assert computed["native_exit"] == computed["supervisor_exit"] == 0 and not computed["reconciled_orphan"]
    assert computed["pid"] == computed["adapter_pid"] == manifest["pid"]
    assert computed["pid"] != computed["supervisor_pid"]
    expected_proofs = {"worker_launched", "adapter_launched", "worker_completed"}
    assert set(computed["proofs"]) == expected_proofs
    for name, ref in computed["proofs"].items():
        verify_pins([ref])
        assert Path(ref["path"]) == computation.parent / f"{name}.json"
        assert read(ref["path"])["claim_token"] == computed["claim_token"]

    prep = Path(row["plan"]["path"]).parent
    oracle_release = prep / "EXPECTED_SCOPE.json"
    verify_pins(list(read(oracle_release)["code"].values()))
    verify_pins(read(prep / "ORACLE_CODE_PINS.json"))
    oracle = load("wave1_frozen_oracle_binding", FROZEN / "oracle_job.py")
    oracle_work = output / "oracle"
    oracle_work.mkdir()
    (oracle_work / "READY.json").write_bytes((prep / "READY.json").read_bytes())
    _, expected = oracle.bind(oracle_work)
    regenerated = expected.calculate(root["projection"], pin(oracle_release), oracle_work / "EXPECTED_CANDIDATE.json")
    old_values = read(root["candidate"]["path"])["values"]
    assert read(regenerated["path"])["values"] == old_values == read(old / "EXPECTED_READY.json")["values"]
    assert len(old_values) == root["samples"] == 72

    original = PIPE / "other39_production"
    sys.path.insert(0, str(original))
    checker = load("wave1_frozen_checker", original / "check.py")
    compute_proofs = [pin(computation), *computed["proofs"].values()]
    result_path = output / "isolated_comparison.json"

    def verified_computation(receipt, producer_pid, real_required):
        assert receipt == result_path and producer_pid == computed["pid"] and real_required
        return compute_proofs

    assert "PIPELINE_TASK_ID" not in os.environ
    compare = FunctionType(checker.compare.__code__,
                           checker.compare.__globals__ | {"settled_attempt": verified_computation})
    receipt_pin, report = compare(pin(old / "REQUEST.json"), pin(old / "EXPECTED_READY.json"),
                                  old / "outputs/real_first", result_path)
    assert report == prior and receipt_pin["sha256"] == pin(old_check)["sha256"]
    partitions = [p["pin"] for p in manifest["partitions"]]
    assert len(partitions) == 52 and sum(p["keys"] for p in manifest["partitions"]) == 73554
    assert len({p["native"] for p in manifest["partitions"]}) == len(partitions)
    assert set((old / "outputs/real_first").glob("native=*.jsonl.gz")) == {Path(p["path"]) for p in partitions}
    assert manifest["canonical_key_sha256"] == acceptance["canonical_key_sha256"]
    column_shapes = Counter()
    for ref in partitions:
        with gzip.open(ref["path"], "rt") as stream:
            for line in stream:
                column_shapes[tuple(sorted(json.loads(line)))] += 1
    columns, = column_shapes
    assert column_shapes[columns] == row["keys"]
    return dict(keys=row["keys"], columns=list(columns), partitions=partitions,
                canonical_key_sha256=manifest["canonical_key_sha256"], previous_native_check_exit=0,
                prior_check_native_exit_receipt=pin(SOURCE_READBACK / "daily6_49_2023.exit"),
                prior_check_run=previous_step["report"],
                accepted_by_V12=pin(acceptance_path), historical_compute_exit=pin(computation),
                verified_original_release=pin(old / "RELEASE.json"), producer_version=manifest["version"],
                frozen_plan=row["plan"], oracle_replay=regenerated, comparison=receipt_pin,
                comparison_readback=report["observed"]["counts"],
                finite_comparison_methods=report["observed"]["literal_finite"],
                production_states=report["observed"]["states"],
                legacy_original_check_exit=None, missing_legacy_post_inputs=[str(p) for p in historical_post_inputs])


def invoke_legacy_guard(original, copy_root):
    tree = ast.parse(ORIGINAL_POST.read_text())
    main = next(fn for fn in tree.body if isinstance(fn, ast.FunctionDef) and fn.name == "main")
    # Include the original checks through native proof validation, before any writes.
    native_loop, = [node for node in main.body if isinstance(node, ast.For)
                    and isinstance(node.target, ast.Name) and node.target.id == "phase"]
    assert [item.value for item in native_loop.iter.elts] == ["compute", "check"]
    main.body = main.body[:main.body.index(native_loop) + 1]
    legacy_run = copy_root / "legacy_run"
    copied_attempt = legacy_run / "state/attempts" / PRIMARY
    copied_attempt.mkdir(parents=True)
    ns = vars(original) | {"HERE": legacy_run, "TASK": PRIMARY}
    exec(compile(ast.Module(body=[main], type_ignores=[]), str(ORIGINAL_POST), "exec"), ns)
    try:
        ns["main"]()
    except FileNotFoundError as error:
        expected = copied_attempt / "check-001/receipt.json"
        assert Path(error.filename) == expected
        expected.parent.mkdir()
        expected.write_bytes((SOURCE_READBACK / "daily6_49_2023_check.json").read_bytes())
        try:
            ns["main"]()
        except KeyError as mismatch:
            assert mismatch.args == ("task_id",)
        else:
            raise AssertionError("Original entry unexpectedly recognized the V1.2 receipt schema")
        return dict(status="LEGACY_ENTRY_MISSING_ORIGINAL_CHECK_RECEIPT",
                    isolated_receipt_rejected_missing_field="task_id",
                    missing=str(owned_native(PRIMARY) / "state/attempts" / PRIMARY / "check-001/receipt.json"))
    raise AssertionError("Original entry unexpectedly admitted isolated V1.2 evidence")


def rehearse(original, raw, evidence, output):
    legacy = original.L
    with TemporaryDirectory(prefix="private-", dir=output) as tmp:
        private = Path(tmp)
        control = private / "control"
        control.mkdir()
        for name in legacy.NAMES:
            (control / name).write_bytes(raw[name])
        guard = invoke_legacy_guard(original, private)
        tree = ast.parse(ORIGINAL_POST.read_text())
        main = next(fn for fn in tree.body if isinstance(fn, ast.FunctionDef) and fn.name == "main")
        changes = next(fn for fn in main.body if isinstance(fn, ast.FunctionDef) and fn.name == "changes")
        constants = [n for n in ast.walk(changes) if isinstance(n, ast.Constant) and n.value == 70410]
        assert len(constants) == 2
        for node in constants:
            node.value = evidence["keys"]
        proposal = output / "rehearsal_evidence.json"
        write(proposal, dict(status="V12_ISOLATED_PROOF_FOR_PRIVATE_REHEARSAL_ONLY",
                             task_id=PRIMARY, review=evidence["accepted_by_V12"], evidence=evidence))
        ns = vars(original) | {"TASK": PRIMARY, "rp": proposal, "evidence": pin(proposal)}
        exec(compile(ast.Module(body=[changes], type_ignores=[]), str(ORIGINAL_POST), "exec"), ns)
        commit = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": ns["changes"]})
        work = private / "journal"
        snapshot = original.S.snapshot

        class InterruptRehearsal(Exception):
            pass

        def interrupt(name):
            if name == legacy.PROGRESS:
                raise InterruptRehearsal

        with legacy.writer(work):
            baseline = snapshot(control)
            assert baseline["raw"] == raw
            try:
                commit(control, work, baseline, [], before_replace=interrupt)
            except InterruptRehearsal:
                interrupted = snapshot(control)["raw"]
                assert interrupted[legacy.PROGRESS] == raw[legacy.PROGRESS]
                assert interrupted[legacy.EVENTS] != raw[legacy.EVENTS]
                assert (work / "active.json").is_file()
            else:
                raise AssertionError("Interruption hook did not run")
            assert legacy.recover(control, work) == [PRIMARY]
            after = snapshot(control)
            assert commit(control, work, after, [], before_replace=interrupt) == []
            assert snapshot(control) == after
        end = after["raw"]
        assert end[legacy.INDEX] == raw[legacy.INDEX]
        assert end[legacy.EVENTS].startswith(raw[legacy.EVENTS])
        appended, = end[legacy.EVENTS][len(raw[legacy.EVENTS]):].splitlines()
        event = json.loads(appended)
        assert event["task_id"] == PRIMARY and event["slots"] == [PRIMARY] and event["keys"] == 73554
        baseline_progress = json.loads(raw[legacy.PROGRESS])
        amended = json.loads(end[legacy.PROGRESS])
        metrics = amended.pop(AXIS)
        before = baseline_progress.pop(AXIS)
        assert amended == baseline_progress
        assert metrics["accepted_bucket_years"] == before["accepted_bucket_years"] + 1
        assert metrics["accepted_keys"] == before["accepted_keys"] + 73554
        return dict(original_gate=guard, scope_constant_replacements=2,
                    original_change_code=pin(ORIGINAL_POST), original_transaction=pin(Path(legacy.__file__)),
                    interruption_before_progress_replace=True, recovered_tasks=[PRIMARY],
                    replay_added=0, index_byte_identical=True, other_progress_identical=True,
                    appended_event_copy_only=event, copy_progress=metrics,
                    official_written=False, acceptance_adapter_adopted=False)


def lock_snapshot():
    lock = PARALLEL / "v12-heavy.lock"
    stat = lock.stat()
    seen = subprocess.run(["lsof", "-nP", str(lock)], capture_output=True, text=True)
    assert seen.returncode in (0, 1)
    lines = seen.stdout.splitlines()
    paths = [
        PARALLEL / "technical/wave6/TRIALS.jsonl",
        PARALLEL / "monthly/wave8/continuation_29_2018/run.log",
        PARALLEL / "fiscal/wave10/queue_wait.log",
    ]
    wanted = [{"LOCK_ACQUIRED", "LOCK_RELEASED"}, {"ENTER_MONTH61_NATIVE_LOCK_QUEUE", "SHARED_HEAVY_LOCK_ACQUIRED"},
              {"PREREQUISITES_OBSERVED"}]
    receipts = {}
    plain_log_lines = {}
    pids = {60892, 70201, 70219}
    for path, events in zip(paths, wanted):
        lines_in_log = path.read_text().splitlines()
        rows = [json.loads(line) for line in lines_in_log if line.startswith("{")]
        plain_log_lines[str(path)] = [line for line in lines_in_log if line and not line.startswith("{")][-4:]
        chosen = [r for r in rows if r.get("event") in events]
        receipts[str(path)] = chosen[-4:]
        for r in chosen[-4:]:
            if isinstance(r.get("pid"), int):
                pids.add(r["pid"])
    pids.update(int(line.split()[1]) for line in lines[1:])
    queue_processes = subprocess.check_output(["ps", "-axo", "pid=,command="], text=True)
    for line in queue_processes.splitlines():
        if "fiscal/wave10/queue_wait.py" in line and line.split(maxsplit=1)[1].startswith(("/Library/", "/Users/")):
            pids.add(int(line.split()[0]))
    ps = subprocess.run(["ps", "-p", ",".join(map(str, sorted(pids))), "-o", "pid,ppid,stat,etime,command"],
                        capture_output=True, text=True)
    return dict(read_only=True, time=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
                path=str(lock), device=stat.st_dev, inode=stat.st_ino, open_descriptors=lines,
                native_processes=ps.stdout.splitlines(), process_receipts=receipts,
                plain_log_lines=plain_log_lines)


def main():
    output = Path(mkdtemp(prefix="check-", dir=HERE))
    result_path = HERE / "RESULT.json"
    if result_path.exists():
        result_path = output / "RESULT.json"
    original = load("wave1_original_daily6_post", ORIGINAL_POST)
    legacy = original.L
    raw = original.S.snapshot(CTL)["raw"]
    baseline_hashes = {name: sha256(contents).hexdigest() for name, contents in raw.items()}
    formal = reconcile(raw, legacy)
    write(output / "coverage.json", formal)
    candidates = {r["task"]: r for r in formal["missing"]}
    # Fewest output keys among the unstarted scopes. Frame counts are preserved as a second cost measure.
    minimum = min((r for r in candidates.values() if not r["original_native_state"]), key=lambda r: r["keys"])
    ranked = [candidates[PRIMARY], candidates[FOLLOW], minimum]
    admitted = {r["task"]: validate_input(r, hash_cache=not r["output_ready"]) for r in ranked}
    evidence = recheck_real(ranked[0], output)
    private = rehearse(original, raw, evidence, output)
    lock = lock_snapshot()
    write(output / "lock_snapshot.json", lock)
    assert all((CTL / name).resolve().is_relative_to(CTL) for name in legacy.NAMES)
    current = original.S.snapshot(CTL)["raw"]
    current_hashes = {name: sha256(contents).hexdigest() for name, contents in current.items()}
    assert json.loads(raw[legacy.PROGRESS])[AXIS] == json.loads(current[legacy.PROGRESS])[AXIS]
    before = formal["formal"]
    after = private["copy_progress"]
    result = dict(
        status="ONE_V12_VERIFIED_BUCKET_YEAR_PRIVATE_TRANSACTION_ONLY",
        time=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        area="02:F03-03", clickup_task_id="14znrcgtw53",
        experience=dict(revision=1, release="7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                        applied=["BASE-RESPONSE-STYLE"]),
        coverage=pin(output / "coverage.json"), handoff_to_controller="REF_REDACTED",
        real_candidate=evidence, private_transaction=private, admission=admitted,
        remaining_candidates=[{k: r[k] for k in ("task", "keys", "frames", "prepared_encoded_cap")} for r in ranked[1:]],
        delta=dict(official_bucket_years_added=0, official_keys_added=0,
                   eligible_for_moderator_review_bucket_years=1, eligible_for_moderator_review_keys=73554,
                   official_remaining_bucket_years=before["planned_bucket_years"] - before["accepted_bucket_years"],
                   official_remaining_keys=before["planned_keys"] - before["accepted_keys"],
                   conditional_remaining_bucket_years=after["planned_bucket_years"] - after["accepted_bucket_years"],
                   conditional_remaining_keys=after["planned_keys"] - after["accepted_keys"],
                   conditional_bucket_year_percentage_point_gain=100 / before["planned_bucket_years"],
                   conditional_key_coverage_percentage_point_gain=after["percent"] - before["percent"],
                   other_axis_keys_credited=0),
        control_hashes_start=baseline_hashes, control_hashes_end=current_hashes,
        observed_same_control_bytes=baseline_hashes == current_hashes,
        lock_snapshot=pin(output / "lock_snapshot.json"), production_recomputed=False,
        historical_database_written=False, original_process_signals_sent=0,
        external_calls=0, official_artifacts_written=False, clickup_written=False)
    write(result_path, result)
    print(json.dumps(dict(status=result["status"], delta=result["delta"], output=str(output), result=str(result_path)), ensure_ascii=False))


if __name__ == "__main__":
    main()
