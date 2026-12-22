"""Read and rehearse Daily59 using the Wave16 evidence method and the original writer."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import launch59 as native

S, W, R, H = native.S, native.W, native.R, native.H
L = H.L
CTL, WORK = H.LEDGER.S.CTL, H.LEDGER.S.WORK
TASK, MONTH, KEYS, SAMPLES = native.TASK, native.MONTH, native.KEYS, native.SAMPLES
BOARD = native.BOARD
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
MONTH_WAVE = S.PARALLEL / "monthly/wave28"
JOB = "moderator_after_fiscal201812_201901"
COORD = MONTH_WAVE / "controller_runs" / JOB
DISPATCH = MONTH_WAVE / "controller_dispatch" / JOB
CANDIDATE = HERE / "CANDIDATE_59_2023.json"
REVIEW = HERE / "COPY_RECOVERY.json"
FISCAL = "FISCAL162_formal_axis_current"
DAY58 = HERE.parents[1] / "wave16/moderator_candidate"
DAY57 = HERE.parents[1] / "wave15/moderator_candidate/verify57.py"
assert S.pin(DAY57)["sha256"] == "e334343f336dac7df39db136032e3ba39b33f45eb0540f4fe862df9431101390"
prior = S.load("_formal_daily57_method", DAY57)
old = prior.old
adapt = old.adapted
publish = adapt(old.prior.publish, {"HERE": HERE})

read_daily_control = adapt(prior.read_control, dict(native=native, COORD=COORD, TASK=TASK, BOARD=BOARD), (
    ('{native.PRIOR,"fiscal162.201808.201809"}',
     '{native.PRIOR,"cross26.00.2016.segment.080_088","fiscal162.201812.201901"}'),
))


def control():
    result_ref, result, prepared, identity, exits, detail = read_daily_control()
    pair, parent = W.checked(detail["result"]), W.checked(detail["parent_wait"])
    joint = W.checked(detail["joint_slot"])
    release = S.pin(DISPATCH / "JOINT_SAME_LOCK_RELEASE.json")
    released = W.checked(release)
    assert released["native_parent_wait"] == detail["parent_wait"]
    assert released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
    assert released["acquired"] and released["closed"] and released["path"] == str(R.LOCK)
    assert (released["device"], released["inode"]) == (detail["device"], detail["inode"])
    when = datetime.fromisoformat
    assert when(parent["at"]) <= when(released["acquired_at"]) <= when(released["closed_at"])
    S.verify_pins([parent["stdout"], parent["stderr"], joint["release"], joint["contract"]])
    launch = S.pin(DISPATCH / "JOINT_LAUNCH.json")
    assert W.checked(launch)["pid"] == parent["pid"]
    wait_ref = S.pin(COORD / "month.exit.json")
    wait = W.checked(wait_ref)
    started = W.checked(wait["launch"])
    assert wait == pair["waits"]["month"] and wait["launch"] == S.pin(COORD / "month.launch.json")
    assert wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == 0
    assert wait["interruption"] is None and not wait["escalated"]
    assert wait["pid"] == started["pid"] and started["parent"] == parent["pid"]
    assert started["inherited_fd"] == detail["fd"]
    assert when(pair["waits"]["daily"]["at"]) < when(wait["at"]) <= when(detail["drain_end"])
    assert not native.D.previous_observer.exact_pid(started["pid"], started["process_identity"])
    S.verify_pins([wait["stdout"], wait["stderr"]])
    month = pair["business"]["month"]
    receipt = W.checked(month["receipt"])
    assert receipt["task_id"] == MONTH and receipt["status"] == "passed" and receipt["complete"]
    assert receipt["observed"]["counts"] == month["coverage"]
    for phase, ref in zip(("compute", "check"), month["exits"], strict=True):
        terminal = W.checked(ref)
        assert terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
        assert not terminal["reconciled_orphan"] and terminal["reason"] is None
        assert all(W.checked(ref)["claim_token"] == terminal["claim_token"] for ref in terminal["proofs"].values())
    dispatch_ref = S.pin(COORD / "MONTH_DISPATCH.json")
    dispatch = W.checked(dispatch_ref)
    private_lock = W.checked(S.pin(COORD / "MONTH_PRIVATE_LOCK.json"))
    assert dispatch["month"]["scope"] == MONTH and dispatch["daily_plan"] == W.checked(prepared)
    declared = W.checked(joint["contract"])
    assert declared["daily"]["owner"] == str(BOARD) and dispatch["month"]["owner"] != str(BOARD)
    assert (private_lock["pid"], private_lock["shared_fd"], private_lock["shared_inode"]) == (
        wait["pid"], detail["fd"], detail["inode"])
    assert private_lock["path"] == dispatch["month"]["private_lock"] and private_lock["inode"] != detail["inode"]
    assert declared["daily"]["private_lock"] != private_lock["path"]
    for phase, ref in zip(("compute", "check"), exits, strict=True):
        terminal = W.checked(ref)
        proof = W.checked(terminal["proofs"]["worker_completed"])
        assert proof["native_exit"] == 0 and proof["adapter_pid"] == terminal["adapter_pid"]
        if phase == "compute":
            assert proof["production_lease"] == {k: detail[k] for k in ("device", "inode", "fd")}
    predecessors = W.checked(result["admission"])["predecessors"]
    S.verify_pins(p["verified_terminal_and_release"] for p in predecessors)
    fiscal_formal = dispatch["queue_clearance"]["fiscal"]["formal_receipt"]
    assert fiscal_formal == W.checked(launch)["formal_fiscal_acceptance"]
    fiscal = W.checked(fiscal_formal)
    assert (fiscal["scope"], fiscal["official_months"], fiscal["official_keys"], fiscal["repeat_added"]) == (
        "fiscal162.201812.201901", 110, 42303384, 0)
    detail.update(month_wait=wait_ref, month_native_exits=month["exits"], same_lock_release=release,
                  parent_launch=launch, month_dispatch=dispatch_ref, fiscal_formal=fiscal_formal,
                  contract=joint["contract"], release_closed_at=released["closed_at"])
    return result_ref, result, prepared, identity, exits, detail


def input_plan():
    proof = W.checked(S.pin(native.PREVIEW))
    fields = proof["frozen"]
    ready, project = (S.read(native.FROZEN / name) for name in ("READY.json", "PROJECTION_SCOPE.json"))
    plan, samples = (W.checked(ready[name]) for name in ("first_bucket_plan", "sample_plan"))
    bound = W.checked(S.pin(native.MATERIAL))
    refs = fields["frozen_controls"]
    assert fields["input_refs"] == bound["input_refs"] and fields["cache"] == plan["parts"]
    assert bound["exact_inputs"] == refs and ready["sample_plan"] == bound["frozen_sample_plan"]
    assert (fields["keys"], fields["samples"], fields["frame_count"]) == (KEYS, SAMPLES, 1319)
    assert plan["existing_cache_reused"] and plan["projected_raw_archive_bytes"] == 0
    readset = {ref["path"]: ref for ref in fields["input_refs"]}
    assert len(readset) == len(fields["input_refs"]) == 31
    return None, ready, plan, samples, project, refs, readset


qualification = adapt(old.prior.qualification_axis, {}, (
    ("ids % 64 == 55", "ids % 64 == 59"), ("== 11906", "== 11242"), ("342 * 250", "335 * 250"),
))
products = adapt(old.prior.verify_products, dict(
    native=native, P=SimpleNamespace(input_plan=input_plan, FORMAL=DAY58 / "MODERATOR_FORMAL_ACCEPTANCE.json"),
    TASK=TASK, KEYS=KEYS, SAMPLES=SAMPLES, BOARD=BOARD, qualification_axis=qualification),
    (('(55, "2023")', '(59, "2023")'),))


def replay_oracle(target):
    """Re-read frozen Parquet payloads and run both independent interpreters."""
    target.mkdir(exist_ok=False)
    source = S.FROZEN / "oracle_job.py"
    assert S.pin(source)["sha256"] == "83e03412fe88f1b8eb500c929cf1986cb59b1fd9bca50d7be67f7a8024d8bd7e"
    adapter = S.load("_formal59_frozen_oracle_replay", source)
    projection_tool, oracle = adapter.bind(target)
    frozen_ready = W.checked(S.pin(native.FROZEN / "READY.json"))
    # The original tools require a private READY and release tied to the newly built projection.
    (target / "READY.json").write_bytes((native.FROZEN / "READY.json").read_bytes())
    projection = projection_tool.materialize(S.pin(native.FROZEN / "PROJECTION_SCOPE.json"),
                                              target / "PROJECTION.json")
    native_projection = S.read(BOARD / "oracle/PROJECTION.json")
    current = W.checked(projection)
    assert {k:v for k,v in current.items() if k != "pid"} == {
        k:v for k,v in native_projection.items() if k != "pid"}
    assert (current["used_frame_count"], len(current["physical"]), len(current["prepared_reads"])) == (392, 34, 12)
    assert not current["source_archives_opened"] and not current["production_results_opened"]
    assert current["samples"] == frozen_ready["sample_plan"]
    for ref in current["prepared_reads"]:
        S.match(ref)
    expected_scope = S.read(BOARD / "oracle/EXPECTED_SCOPE.json")
    local_scope = publish(target / "EXPECTED_SCOPE.json", expected_scope | {"projection": projection})
    replay = oracle.calculate(projection, local_scope, target / "EXPECTED_CANDIDATE.json")
    observed, original = W.checked(replay), S.read(BOARD / "oracle/EXPECTED_CANDIDATE.json")
    independent = S.read(BOARD / "EXPECTED_READY.json")
    differences = {"pid", "release", "input_projection"}
    assert {k:v for k,v in observed.items() if k not in differences} == {
        k:v for k,v in original.items() if k not in differences}
    assert observed["values"] == independent["values"] and len(observed["values"]) == SAMPLES
    return dict(projection=projection, expectation=replay, expected_scope=local_scope, original_values_match=True,
                frame_count=current["used_frame_count"], security_count=len(current["physical"]),
                cache_reads=len(current["prepared_reads"]), source_archives=0,
                computation_source=S.pin(source), production_operators_imported=False)


def resources(result, exits, detail, inputs):
    plan = W.checked(inputs["plan"])
    cfg = W.checked(result["config"])
    policy = W.checked(result["policy"])
    for entry in policy["entries"]:
        S.verify_pins(entry["pins"])
    caps = plan["caps"]
    expected = (1073741824, 2, 67108864)
    fields = ("rss_bytes", "threads", "output_bytes")
    assert tuple(caps[k] for k in fields) == expected
    limits = cfg["resource_limits"]
    assert limits["min_free_disk_bytes"] == caps["min_free_disk_bytes"] == 8589934592
    for lane in ("daily6", "comparison"):
        assert tuple(limits["classes"][lane][k] for k in fields) == expected
    physical = W.checked(result["ready"])
    group = W.checked(detail["contract"])["resource_group"]
    assert group == dict(rss=3221225472, threads=4, output_bytes=134217728, disk_reserve=8589934592)
    peak = {phase: W.checked(ref)["peak_group_rss_sampled"]
            for phase, ref in zip(("compute", "check"), exits, strict=True)}
    assert all(0 < value <= caps["rss_bytes"] for value in [physical["peak_rss_bytes"], *peak.values()])
    scheduled = W.checked(result["calculation_status"])["resources"]
    assert scheduled["state_volume_free_disk_bytes"] >= group["disk_reserve"] + group["output_bytes"]
    assert physical["bytes_written"] == 5219676 <= caps["output_bytes"]
    assert physical["reads"]["prepared"] == plan["parts"]
    assert physical["reads"]["row_groups"] == 591 <= plan["exact_candidate_frame_count"]
    assert physical["reads"]["source_archives"] == 0 and len(plan["parts"]) == 12
    assert all(ref in inputs["readset"] for ref in [plan["calendar"], plan["qual_npz"], *plan["parts"]])
    cache_size = sum(ref["bytes"] for ref in plan["parts"])
    logical_size = sum(ref["bytes"] for ref in [plan["calendar"], plan["qual_npz"], *plan["parts"]])
    assert cache_size == 54481080 and logical_size == 78536161 < caps["logical_input_bytes"]
    return dict(caps=caps, pair_caps=group, peak_group_rss_sampled=peak,
                producer_self_peak_rss_bytes=physical["peak_rss_bytes"],
                scheduler_terminal_resources=scheduled, bytes_written=physical["bytes_written"],
                cache_bytes=cache_size, payload_bytes=logical_size, cache_parts=len(plan["parts"]),
                frame_count=physical["reads"]["row_groups"], frame_cap=plan["exact_candidate_frame_count"],
                raw_archive_reads=0, approved_read_refs=len(inputs["readset"]))


def observation(snapshot):
    raw = snapshot["raw"]
    progress = json.loads(raw[L.PROGRESS])
    fiscal = progress[FISCAL]
    return dict(files={name: L.sha(data) for name, data in raw.items()}, events_bytes=len(raw[L.EVENTS]),
                axes={name: L.sha(L.wire(value)) for name, value in progress.items()}, daily=progress[S.AXIS],
                fiscal=dict(months=len(fiscal["accepted_periods"]), keys=fiscal["accepted_keys"]))


def movement(baseline, snapshot):
    current = observation(snapshot)
    events = snapshot["raw"][L.EVENTS]
    assert L.sha(events[:baseline["events_bytes"]]) == baseline["files"][L.EVENTS], "EVENT_PREFIX_CHANGED"
    return dict(changed_files=[name for name in L.NAMES if current["files"][name] != baseline["files"][name]],
                changed_axes=sorted(name for name in current["axes"].keys() | baseline["axes"].keys()
                                    if current["axes"].get(name) != baseline["axes"].get(name)),
                appended_events=[{k: event.get(k) for k in ("event", "task_id", "keys")}
                                 for event in map(json.loads, events[baseline["events_bytes"]:].splitlines())],
                exact_prior_event_prefix_preserved=True, fiscal=current["fiscal"])


def collect(snapshot):
    baseline = observation(snapshot)
    assert baseline["fiscal"] == dict(months=110, keys=42303384)
    assert (baseline["daily"]["accepted_bucket_years"], baseline["daily"]["accepted_keys"]) == (897, 53498412)
    sequence = native.formal_position()
    result_ref, result, prepared, identity, exits, detail = control()
    fiscal = W.checked(detail["fiscal_formal"])
    assert fiscal["formal_index"]["sha256"] == baseline["files"][L.INDEX]
    assert fiscal["formal_index"]["bytes"] == len(snapshot["raw"][L.INDEX])
    progress = json.loads(snapshot["raw"][L.PROGRESS])
    assert {"201812", "201901"} <= set(progress[FISCAL]["accepted_periods"])
    events = list(map(json.loads, snapshot["raw"][L.EVENTS].splitlines()))
    assert sum(event.get("task_id") == fiscal["task"] for event in events) == 1
    assert sequence["previous_event"] == result["formal_readback"]["previous_event"]
    for name in ("queue", "frozen_matrix", "original_paused_checkpoint"):
        S.match(sequence[name])

    product_path = HERE / "INDEPENDENT_PRODUCT_READBACK.json"
    if product_path.exists():
        replay = S.read(product_path)["product_replay"]
        S.verify_pins(replay[k] for k in ("projection", "expectation", "expected_scope", "stdout", "computation_source"))
        assert replay["native_exit"] == 0 and replay["original_values_match"]
    else:
        replay_dir = Path(mkdtemp(prefix="sample-replay-", dir=HERE)) / "oracle"
        argv = [R.PYTHON, "-B", "-u", str(Path(__file__)), "replay-oracle", str(replay_dir)]
        completed = subprocess.run(argv, capture_output=True, timeout=40)
        (replay_dir.parent / "stdout").write_bytes(completed.stdout)
        (replay_dir.parent / "stderr").write_bytes(completed.stderr)
        completed.check_returncode()
        replay = json.loads(completed.stdout)
        replay.update(argv=argv, native_exit=completed.returncode, stdout=S.pin(replay_dir.parent / "stdout"))
    summary, sample_rows, inputs = products(result, identity, exits)
    measures = resources(result, exits, detail, inputs)
    check = publish(product_path, dict(
        task=TASK, structure=summary, comparisons=sample_rows, snapshots=inputs, product_replay=replay,
        native=detail, resources=measures, all_keys_independent_arithmetic=False,
        actual_vendor_timestamps_known=False, effects=False))
    candidate = publish(CANDIDATE, dict(
        status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE, task_id=TASK,
        keys=KEYS, samples=SAMPLES, calculate_only=True, effects=False, efficacy_authorized=False,
        all_keys_independent_arithmetic=False, identity=identity, canonical_key_sha256=summary["digest"],
        states=summary["states"], columns=summary["columns"], result=result_ref, outer_wait=detail["daily_wait"],
        pair=detail["result"], native_exits=exits, B_receipt=result["receipt"], manifest=result["ready"],
        partitions=result["partitions"], frozen=sequence["frozen_matrix"], scheduler_exit=result["scheduler_exit"],
        prepared=prepared, pair_terminal=detail, independent_product_readback=check,
        prior_formal_event=sequence["previous_event"], frozen_queue=sequence["queue"], fiscal_at_collection=baseline["fiscal"]))
    return candidate, detail


bound = dict(HERE=HERE, TASK=TASK, KEYS=KEYS, SAMPLES=SAMPLES, CANDIDATE=CANDIDATE,
             native=native, publish=publish, __file__=__file__)
transaction = adapt(old.transaction, bound)
delta = adapt(old.delta, bound)
verify_rejections = adapt(old.verify_rejections, bound)
interrupt = adapt(old.child_interrupt, bound | dict(transaction=transaction))


def copy_control(root, raw):
    control_dir = root / "control"
    control_dir.mkdir()
    for name, contents in raw.items():
        L.durable(control_dir / name, contents)
    return control_dir, root / "journal"


def check_position(changes, control_dir, snapshot, ref, candidate):
    added, proposed = changes(control_dir, snapshot, [ref])
    events = [event for event in map(json.loads, snapshot["raw"][L.EVENTS].splitlines())
              if event.get("event") == S.EVENT]
    if added:
        assert added == [TASK] and events[-1] == candidate["prior_formal_event"]
        queue = W.checked(candidate["frozen_queue"])["tasks"]
        booked = {event["task_id"] for event in events}
        assert queue[190:193] == [native.PRIOR, TASK, "other39-daily6.60.2023"]
        assert next(task for task in queue if task not in booked) == TASK
    else:
        assert not proposed
    return added


def apply_to(control_dir, journal, ref, candidate, baseline):
    changes, commit, _ = transaction(ref)
    with L.writer(journal):
        recovered = L.recover(control_dir, journal)
        before = H.LEDGER.S.snapshot(control_dir)
        shared = movement(baseline, before)
        expected = check_position(changes, control_dir, before, ref, candidate)
        added = commit(control_dir, journal, before, [ref])
        assert added == expected
        after = H.LEDGER.S.snapshot(control_dir)
        if added:
            event, axis = delta(before, after, ref)
        else:
            assert before == after
            event, = [e for e in map(json.loads, after["raw"][L.EVENTS].splitlines())
                      if e.get("event") == S.EVENT and e.get("task_id") == TASK]
            axis = json.loads(after["raw"][L.PROGRESS])[S.AXIS]
        repeat = commit(control_dir, journal, after, [ref])
        assert repeat == [] and H.LEDGER.S.snapshot(control_dir) == after
    return dict(candidate=ref, added=added, recovered_before_commit=recovered,
                event=event, repeat_added=repeat, progress=axis, shared_since_copy=shared,
                before=observation(before), after=observation(after),
                other_axes_and_fiscal_index_unchanged=True)


def rehearse():
    import select

    before = H.raw_formal()
    ref, detail = collect(before)
    candidate = W.checked(ref)
    baseline = observation(before)
    initial = HERE / "BASELINE_OBSERVATION.json"
    initial_ref = publish(initial, baseline) if not initial.exists() else S.pin(initial)
    observed_drift = movement(W.checked(initial_ref), before)
    assert S.AXIS not in observed_drift["changed_axes"]
    assert all(e["event"] != S.EVENT for e in observed_drift["appended_events"])
    baseline_ref = initial_ref if W.checked(initial_ref) == baseline else publish(
        HERE / f"BASELINE_{baseline['files'][L.EVENTS][:16]}.json", baseline)
    changes, commit, sources = transaction(ref)
    trials = []
    for point, stop in (("events", L.EVENTS), ("progress", L.PROGRESS)):
        root = Path(mkdtemp(prefix="copy-crash-", dir=HERE))
        copied, journal = copy_control(root, before["raw"])
        args = [R.PYTHON, "-B", "-u", str(Path(__file__)), "interrupt-copy", str(root), ref["sha256"], point]
        with (root / "child.stderr").open("xb") as err:
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=err, text=True) as child:
                try:
                    assert select.select([child.stdout], [], [], 20)[0]
                    marker = json.loads(child.stdout.readline())
                    assert (marker["pid"], marker["before"]) == (child.pid, stop)
                    assert S.pin(journal / "active.json") == marker["journal"]
                finally:
                    if child.poll() is None:
                        child.kill()
                    return_code = child.wait(timeout=10)
        assert return_code == -signal.SIGKILL
        stopped = H.LEDGER.S.snapshot(copied)["raw"]
        original = before["raw"]
        assert stopped[L.PROGRESS] == original[L.PROGRESS] and stopped[L.INDEX] == original[L.INDEX]
        assert (stopped[L.EVENTS] != original[L.EVENTS]) == (point == "progress")
        durable = publish(root / "journal_after_sigkill.json", W.checked(marker["journal"]))
        crash = publish(root / "SIGKILL.json", dict(marker=marker, native_return_code=return_code, argv=args,
                        files_after_death={name: L.sha(blob) for name, blob in stopped.items()}))
        with L.writer(journal):
            assert L.recover(copied, journal) == [TASK]
            after = H.LEDGER.S.snapshot(copied)
            assert commit(copied, journal, after, [ref]) == []
            assert H.LEDGER.S.snapshot(copied) == after and not (journal / "active.json").exists()
        event, axis = delta(before, after, ref)
        rejected = verify_rejections(changes, copied, after, ref, event)
        trials.append(dict(before_replace=stop, durable_journal_after_death=durable, native_death=crash,
                           recovered=[TASK], recovered_keys=KEYS, repeat_added=0, event=event, projected=axis,
                           rejected=rejected, copied_control={name: S.pin(copied / name) for name in L.NAMES},
                           index_byte_identical=True, other_axes_equal=True, prefix_byte_identical=True))

    checks = {}
    for case in ("real_baseline", "synthetic_other_family_append"):
        raw = before["raw"].copy()
        if case == "synthetic_other_family_append":
            progress = json.loads(raw[L.PROGRESS])
            progress["MONTH61_formal_axis_current"]["candidate_rehearsal_marker"] = case
            index = json.loads(raw[L.INDEX])
            index["candidate_rehearsal_marker"] = case
            raw[L.PROGRESS] = L.wire(progress)
            raw[L.INDEX] = L.wire(index)
            raw[L.EVENTS] += (json.dumps(dict(event="COPY_ONLY_OTHER_FAMILY", task_id=case, keys=1)) + "\n").encode()
        root = Path(mkdtemp(prefix="formal-copy-", dir=HERE))
        copied, journal = copy_control(root, raw)
        first = apply_to(copied, journal, ref, candidate, baseline)
        second = apply_to(copied, journal, ref, candidate, baseline)
        assert first["added"] == [TASK] and second["added"] == []
        assert first["event"] == second["event"] and first["after"] == second["after"]
        assert first["before"]["files"][L.INDEX] == first["after"]["files"][L.INDEX]
        assert first["progress"]["accepted_keys"] == 53565864
        assert first["progress"]["accepted_bucket_years"] == 898
        checks[case] = dict(first=first, repeated=second, copied_control={n: S.pin(copied / n) for n in L.NAMES})
    copy_check = publish(HERE / "FORMAL_COMMAND_COPY_CHECK.json", checks)

    current = H.raw_formal()
    shared_changes = movement(baseline, current)
    assert S.AXIS not in shared_changes["changed_axes"]
    assert all(e["event"] != S.EVENT for e in shared_changes["appended_events"])
    report = publish(REVIEW, dict(
        status="PASS_DAILY59_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY", scope=TASK,
        candidate=ref, canonical_shared_writer=str(WORK), shared_transaction_version=sources,
        baseline_observation=baseline_ref, pair_terminal=detail, trials=trials, formal_command_copy_check=copy_check,
        official_unchanged=before == current, shared_changes=shared_changes,
        initial_baseline=initial_ref, actual_concurrent_change_from_initial=observed_drift,
        formal_writes=0, production_lock_opened=False, clickup_written=False, at=R.now()))
    print(json.dumps(dict(candidate=ref, rehearsal=report), ensure_ascii=False))


def formal_gate(candidate_sha, review_sha):
    ref, review_ref = S.pin(CANDIDATE), S.pin(REVIEW)
    assert (ref["sha256"], review_ref["sha256"]) == (candidate_sha, review_sha)
    candidate, review = W.checked(ref), W.checked(review_ref)
    assert (candidate["task_id"], candidate["keys"], candidate["samples"], candidate["provenance_route"]) == (
        TASK, KEYS, SAMPLES, ROUTE)
    assert candidate["status"] == "CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION"
    assert candidate["calculate_only"] and not candidate["efficacy_authorized"] and not candidate["effects"]
    assert review["status"] == "PASS_DAILY59_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY"
    assert review["candidate"] == ref and review["formal_writes"] == 0 and review["canonical_shared_writer"] == str(WORK)
    assert review["shared_changes"]["exact_prior_event_prefix_preserved"]
    assert review["shared_transaction_version"] == transaction(ref)[2]
    assert {trial["before_replace"] for trial in review["trials"]} == {L.EVENTS, L.PROGRESS}
    for trial in review["trials"]:
        assert trial["recovered"] == [TASK] and trial["repeat_added"] == 0 and trial["recovered_keys"] == KEYS
        assert W.checked(trial["native_death"])["native_return_code"] == -signal.SIGKILL
        S.match(trial["durable_journal_after_death"])
        S.verify_pins(trial["copied_control"].values())
    S.match(review["formal_command_copy_check"])
    S.verify_pins([candidate[k] for k in ("result", "outer_wait", "pair", "B_receipt", "manifest", "frozen",
                                        "scheduler_exit", "prepared", "independent_product_readback", "frozen_queue")])
    S.verify_pins([*candidate["partitions"], *candidate["native_exits"]])
    product = W.checked(candidate["independent_product_readback"])
    replay = product["product_replay"]
    S.verify_pins(replay[k] for k in ("projection", "expectation", "expected_scope", "stdout", "computation_source"))
    S.verify_pins(product["snapshots"]["readset"])
    assert replay["native_exit"] == 0 and replay["original_values_match"]
    result_ref, _, _, _, _, detail = control()
    assert candidate["result"] == result_ref and candidate["pair_terminal"] == review["pair_terminal"] == detail
    return ref, candidate, W.checked(review["baseline_observation"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("rehearse")
    oracle = modes.add_parser("replay-oracle")
    oracle.add_argument("target", type=Path)
    child = modes.add_parser("interrupt-copy")
    child.add_argument("folder")
    child.add_argument("digest")
    child.add_argument("point", choices=("events", "progress"))
    for mode in ("formal-check", "apply-official"):
        command = modes.add_parser(mode)
        command.add_argument("--candidate-sha256", required=True)
        command.add_argument("--review-sha256", required=True)
    args = parser.parse_args()
    if args.mode == "rehearse":
        rehearse()
        return
    if args.mode == "interrupt-copy":
        interrupt(args.folder, args.digest, args.point)
        return
    if args.mode == "replay-oracle":
        assert args.target.resolve() == args.target and args.target.is_relative_to(HERE)
        print(json.dumps(replay_oracle(args.target), ensure_ascii=False))
        return
    ref, candidate, baseline = formal_gate(args.candidate_sha256, args.review_sha256)
    if args.mode == "formal-check":
        snapshot = H.raw_formal()
        changes, _, _ = transaction(ref)
        report = dict(status="PASS_FORMAL_COMMAND_READONLY", candidate=ref,
                      preview_add=check_position(changes, CTL, snapshot, ref, candidate),
                      shared_since_copy=movement(baseline, snapshot), observed=observation(snapshot))
    else:
        # Reserved for the root controller after it serializes the formal receipts.
        report = apply_to(CTL, WORK, ref, candidate, baseline)
        report.update(status="PASS_DAILY_59_2023_FORMAL", rehearsal=S.pin(REVIEW), at=R.now())
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
