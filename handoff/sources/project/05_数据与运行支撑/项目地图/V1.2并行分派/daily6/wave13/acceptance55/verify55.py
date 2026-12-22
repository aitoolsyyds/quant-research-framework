"""Read the completed 55/2023 run and rehearse posting on an isolated ledger."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
from hashlib import sha256
import json
from math import isclose, isfinite
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import FunctionType

import numpy as np

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
import launch55 as native

P, S, W, R = native.P, native.S, native.W, native.R
H, TASK, BOARD = P.H, P.TASK, P.BOARD
KEYS, SAMPLES, L = P.KEYS, P.SAMPLES, H.L
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
COORD = S.PARALLEL / "monthly/wave24/controller_runs/mp33_dp55_20261208_1537"
CANDIDATE = HERE / "CANDIDATE_55_2023.json"
KEY_FIELDS = ("period_id", "native_security_id", "source_id", "component_id")


def publish(path, value):
    assert path.resolve() == path and path.is_relative_to(HERE)
    wire = (json.dumps(value, indent=2, ensure_ascii=False) + "\n").encode()
    if path.is_file():
        assert path.read_bytes() == wire, path
    else:
        with path.open("xb") as stream:
            stream.write(wire)
    return S.pin(path)


def read_control():
    result_ref = S.pin(native.RESULT)
    result = W.checked(result_ref)
    assert (result["scope_id"], result["status"], result["formal_writes"]) == (TASK, "PASS", 0)
    admission = W.checked(result["admission"])
    slot = W.checked(admission["slot"])
    assert admission["slot"] == S.pin(COORD / "DAILY_SLOT.json") and slot["scope"] == TASK
    assert slot["staging"] == S.pin(native.MATERIAL) and slot["board"] == str(BOARD)
    joint = W.checked(slot["joint_control_source"])
    assert slot["joint_control_source"] == S.pin(COORD / "JOINT_SLOT.json")
    assert joint["pair"] == [TASK, "month61.33.2015"]
    assert joint["controller_identity"] == slot["controller_identity"]
    assert joint["shared_lock"] == slot["shared_lock"]
    pair_ref = S.pin(COORD / "RESULT.json")
    pair = W.checked(pair_ref)
    assert pair["status"] == "PASS_PAIR" and pair["production"] and not pair["formal_write"] and not pair["problems"]
    assert pair["shared_fd_closed"] and not pair["explicit_unlock"]
    drain = pair["drain"]
    assert drain["all_other_openers_gone"] and drain["other_openers"] == [] and drain["remaining_identities"] == {}
    acquisition = W.checked(pair["acquisition"])
    physical_lock = R.LOCK.stat()
    assert pair["acquisition"] == S.pin(COORD / "LOCK_ACQUIRED.json")
    assert acquisition["pid"] == joint["controller_pid"] == slot["controller_pid"]
    assert acquisition["lock"] == str(R.LOCK) == slot["shared_lock"]["path"]
    assert (acquisition["device"], acquisition["inode"]) == (physical_lock.st_dev, physical_lock.st_ino)
    assert (acquisition["fd"], acquisition["device"], acquisition["inode"]) == (
        admission["fd"], admission["device"], admission["inode"])
    waits, launches = {}, {}
    for branch in ("daily", "month"):
        wait_ref = S.pin(COORD / f"{branch}.exit.json")
        wait = W.checked(wait_ref)
        start = W.checked(wait["launch"])
        assert pair["waits"][branch] == wait and wait["launch"] == S.pin(COORD / f"{branch}.launch.json")
        assert wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == 0
        assert wait["interruption"] is None and not wait["escalated"]
        assert wait["pid"] == start["pid"] and start["parent"] == acquisition["pid"]
        assert start["inherited_fd"] == acquisition["fd"]
        assert not native.D.previous_observer.exact_pid(start["pid"], start["process_identity"])
        S.verify_pins([wait["stdout"], wait["stderr"]])
        waits[branch], launches[branch] = wait_ref, start
    outer = pair["waits"]["daily"]
    assert outer["pid"] == admission["pid"] and launches["daily"]["process_identity"] == admission["identity"]
    assert W.checked(outer["stdout"]) == result_ref == pair["business"]["daily"]["result"]
    assert pair["business"]["daily"]["receipt"] == result["receipt"]
    assert pair["business"]["daily"]["exits"] == [result["native"][x]["exit"] for x in ("compute", "check")]
    assert pair["business"]["daily"]["coverage"] == dict(numeric=result["independent_comparison"],
                                                        structure=result["structure"])
    assert not native.D.previous_observer.exact_pid(acquisition["pid"], joint["controller_identity"])
    openers = R.process_snapshot()
    stopped = {acquisition["pid"], *(start["pid"] for start in launches.values())}
    assert stopped.isdisjoint(map(int, openers["openers"])) and not openers["acquisition_attempted"]
    when = datetime.fromisoformat
    assert when(acquisition["at"]) < when(outer["at"]) < when(pair["waits"]["month"]["at"]) <= when(drain["at"])
    prepared_ref = S.pin(COORD / "DAILY_PREPARED.json")
    prepared = W.checked(prepared_ref)
    assert prepared == pair["daily_plan"]
    assert prepared["task"] == TASK and prepared["parent_pid"] == outer["pid"]
    assert prepared["config"] == result["config"] and prepared["policy"] == result["policy"]
    assert set(prepared["native_preparation"]) == set(native.PHASES)
    for item in prepared["native_preparation"].values():
        S.verify_pins(item.values())
        terminal = W.checked(item["exit"])
        assert terminal["native_exit"] == 0 and terminal["native_wait"] and terminal["reason"] is None
        assert terminal["launch"] == item["launch"] and terminal["log"] == item["log"]
    scheduler = W.checked(result["scheduler_exit"])
    scheduler_start = W.checked(scheduler["launch"])
    S.match(scheduler["log"])
    assert scheduler["pid"] == scheduler_start["pid"] and scheduler["native_exit"] == 0
    assert scheduler["native_wait"] and scheduler["reason"] is None
    assert scheduler_start["parent_pid"] == outer["pid"] and scheduler_start["shared_lease_fd"] == admission["fd"]
    run_exits = []
    for phase in ("compute", "check"):
        item = result["native"][phase]
        terminal = W.checked(item["exit"])
        assert terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
        assert terminal["reason"] is None and not terminal["reconciled_orphan"] and terminal["mode"] == "fresh"
        assert terminal["proofs"] == item["proofs"]
        S.match(item["worker_log"])
        for ref in terminal["proofs"].values():
            assert W.checked(ref)["claim_token"] == terminal["claim_token"]
        run_exits.append(item["exit"])
    state = W.checked(S.pin(BOARD / "state/status.json"))
    assert (state["counts"]["passed"], state["counts"]["total"], state["active_tasks"], state["issues"]) == (1, 1, [], [])
    assert state["versions"]["config_sha256"] == result["config"]["sha256"]
    assert state["versions"]["policy_sha256"] == result["policy"]["sha256"]
    pair_evidence = dict(result=pair_ref, lock_receipt=pair["acquisition"], joint_slot=slot["joint_control_source"],
                         waits=waits, controller_identity=joint["controller_identity"], fd=acquisition["fd"],
                         device=acquisition["device"], inode=acquisition["inode"], closed=True,
                         daily_end=outer["at"], month_end=pair["waits"]["month"]["at"], drain_end=drain["at"])
    return result_ref, result, prepared_ref, prepared["identity"], run_exits, pair_evidence, openers


def qualification_axis(plan):
    qual = W.checked(plan["qual_index"])
    apps = {a["observation_session"]: a for a in qual["appointments"]}
    assert len(apps) == len(qual["appointments"]) == 250 and list(apps) == sorted(apps)
    ref = plan["qual_npz"]
    S.match(ref)
    with np.load(ref["path"], allow_pickle=False) as roster:
        ids, status = roster["native"], roster["state"]
        assert len(set(ids.tolist())) == len(ids) and status.shape == (len(apps), len(ids))
        assert [a["decision_session"] for a in apps.values()] == roster["date"].tolist()
        cols = np.flatnonzero(ids % 64 == 55)
        subset = status[:, cols]
        rows, eligible_cols = np.where(subset == qual["state_codes"]["ELIGIBLE"])
        dates = list(apps)
        pairs = {(dates[i], int(ids[cols[j]])) for i, j in zip(rows, eligible_cols)}
        counts = {name: int(np.count_nonzero(subset == code)) for name, code in qual["state_codes"].items()}
    S.match(ref)
    assert len(pairs) == counts["ELIGIBLE"] == 11906 and sum(counts.values()) == 342 * 250
    return apps, pairs, counts


def verify_products(result, identity, run_exits):
    ready, b = map(W.checked, (result["ready"], result["receipt"]))
    _, frozen_ready, plan, sample_plan, _, frozen_refs, readset = P.input_plan()
    S.verify_pins([*frozen_refs, *readset.values(), *result["oracle"]])
    cfg, policy = map(W.checked, (result["config"], result["policy"]))
    assert policy and cfg["stage"] == "calculation_correctness_only" and not cfg["efficacy_authorized"]
    task, = cfg["tasks"]
    assert task["id"] == TASK and task["resume_policy"] == "fresh_only" and task["max_attempts"] == 1
    S.verify_pins(task["inputs"])
    release_ref = S.pin(BOARD / "RELEASE.json")
    S.verify_pins(W.checked(release_ref)["pins"])
    request = W.checked(ready["request"])
    assert request["mode"] == "prepared_real" and request["origin"] == ready["origin"] == "REAL"
    assert request["plan"] == frozen_ready["first_bucket_plan"] and request["output"] == str(native.OUT)
    assert ready["scope"] == plan["scope"] and (ready["scope"]["bucket"], ready["scope"]["year"]) == (55, "2023")
    assert not ready["effects"] and ready["version"] == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
    assert ready["pid"] == W.checked(run_exits[0])["adapter_pid"]
    assert ready["reads"]["mask"] == plan["qual_npz"] and ready["reads"]["calendar"] == plan["calendar"]
    assert ready["reads"]["prepared"] == plan["parts"] and ready["reads"]["source_archives"] == 0
    assert (b["status"], b["complete"], b["task_id"], b["task_identity"]) == ("passed", True, TASK, identity)
    assert not b["efficacy_authorized"] and not b["effects"] and b["scope"]["serial"] == plan["scope"]
    assert b["observed"]["counts"] == dict(structure=result["structure"], numeric=result["independent_comparison"])
    assert result["structure"] == dict(checked=KEYS, expected=KEYS, differences=0, mode="full")
    assert result["independent_comparison"] == dict(checked=SAMPLES, expected=SAMPLES, differences=0,
                                                   mode="prespecified_sample")
    assert b["observed"]["pins"][:5] == [result["ready"], ready["request"], request["independent_ready"],
                                         plan["qual_npz"], run_exits[0]]
    S.verify_pins(b["observed"]["pins"])
    expected_ref = request["independent_ready"]
    expected = W.checked(expected_ref)
    assert expected["status"] == "OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY"
    assert expected["plan"] == request["plan"] and expected["samples"] == frozen_ready["sample_plan"]
    assert expected["tolerance"] == sample_plan["tolerance"] == {"abs": 1e-12, "rel": 1e-12}
    assert not expected["production_operators_imported"] and not expected["production_results_opened"]
    oracle_fields = ("release", "input_projection", "candidate", "native_parent_review")
    S.verify_pins([expected[name] for name in oracle_fields])
    raw_expected, oracle_review = map(W.checked, (expected["candidate"], expected["native_parent_review"]))
    assert raw_expected["values"] == expected["values"] and raw_expected["samples"] == expected["samples"]
    assert oracle_review["candidate"] == expected["candidate"] and oracle_review["projection"] == expected["input_projection"]
    assert oracle_review["native"] == result["oracle"] and oracle_review["task"] == TASK
    targets = {tuple(row["key"]): row for row in expected["values"]}
    assert len(targets) == len(expected["values"]) == SAMPLES
    assert set(targets) == {tuple(row["key"]) for row in sample_plan["samples"]}
    assert Counter(k[2] for k in targets) == {source: 12 for source in S.SOURCES}

    apps, security_days, mask_counts = qualification_axis(plan)
    sources = {f["source_id"]: f for f in plan["sources"]}
    assert set(sources) == set(S.SOURCES) and mask_counts == ready["mask_counts"]
    expected_keys = {(*pair, source, "raw") for pair in security_days for source in sources}
    prior_schema = W.checked(W.checked(S.pin(P.FORMAL))["candidate"])["columns"]
    keys, samples, states, terms, ordered = set(), [], Counter(), Counter(), sha256()
    observed_parts = set()
    assert result["partitions"] == [p["pin"] for p in ready["partitions"]]
    assert len(ready["partitions"]) == 51 and ready["bytes_written"] == sum(p["bytes"] for p in result["partitions"])
    for part in ready["partitions"]:
        member = Path(part["pin"]["path"])
        assert member == native.OUT / f'native={part["native"]}.jsonl.gz' and member not in observed_parts
        observed_parts.add(member)
        S.match(part["pin"])
        count = 0
        with gzip.open(member, "rt", encoding="utf-8") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[field] for field in KEY_FIELDS)
                assert sorted(row) == prior_schema and key in expected_keys and key not in keys
                assert key[1] == part["native"] and row["security_id"] == f"SHARADAR:{key[1]}"
                keys.add(key)
                ordered.update((json.dumps(key, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
                count += 1
                state, value = row["state"], row["raw"]
                states[state] += 1
                source, appointment = sources[key[2]], apps[key[0]]
                for field in ("source_version", "project_version", "parameters", "variant_key"):
                    assert row[field] == source[field]
                assert row["origin"] == "REAL" and not row["effects"] and row["unit"] == "dimensionless"
                assert row["actual_available_at"] is row["actual_published_at"] is None
                assert row["economic_unit"] == source["unit"] and row["signal_available_at"] == appointment["score_at"]
                assert row["qualification_model_at"] == appointment["qualification_asof_at"]
                assert row["qualification_model_at"] <= row["latest_required_at"] <= row["signal_available_at"]
                assert row["latest_input_available_at"] is None or row["latest_input_available_at"] <= row["latest_required_at"]
                deps = {(d["observation"], d["field"]) for d in row["dependencies"]}
                assert len(deps) == len(row["dependencies"]) and all(day <= key[0] and field in source["fields"] for day, field in deps)
                assert row["input_manifest_sha256"] == plan["native_index"]["sha256"]
                if state == "FINITE":
                    assert type(value) is float and isfinite(value)
                    assert row["exact_fraction"] is None or float(Fraction(row["exact_fraction"])) == value
                else:
                    assert state in {"SOURCE_NULL", "HELD"} and value is row["exact_fraction"] is None
                if key not in targets:
                    continue
                target = targets[key]
                assert state == target["state"]
                if state != "FINITE":
                    rule = "state"
                elif "exact" in target:
                    assert row["exact_fraction"] == target["exact"]
                    rule = "exact"
                else:
                    assert isclose(value, target["raw"], abs_tol=1e-12, rel_tol=1e-12)
                    rule = "tolerance"
                if "reason" in target:
                    assert any(target["reason"] in reason for reason in row["reasons"])
                terms[rule] += 1
                samples.append(dict(key=key, state=state, rule=rule, output=value, expected=target.get("raw"),
                                    exact_fraction=row["exact_fraction"], expected_fraction=target.get("exact"),
                                    expected_reason=target.get("reason"), match=True))
        assert count == part["keys"]
        S.match(part["pin"])
    assert observed_parts == set(native.OUT.glob("native=*.jsonl.gz"))
    assert keys == expected_keys and len(keys) == ready["keys"] == KEYS
    assert ordered.hexdigest() == ready["canonical_key_sha256"] and states == b["observed"]["states"] == ready["states"]
    assert len(samples) == SAMPLES and {name: terms[name] for name in ("exact", "tolerance")} == b["observed"]["literal_finite"]
    result_summary = dict(columns=prior_schema, keys=KEYS, duplicate_keys=0, missing_keys=0, extra_keys=0,
                          digest=ordered.hexdigest(), states=states, partition_count=len(observed_parts),
                          security_days=len(security_days), qualification_counts=mask_counts, sample_count=len(samples),
                          sample_rules=terms, sample_differences=0)
    inputs = dict(plan=request["plan"], request=ready["request"], release=release_ref, expected=expected_ref,
                  sample_plan=expected["samples"], qualification_snapshot=plan["qual_npz"],
                  qualification_index=plan["qual_index"], calendar=plan["calendar"], readset=list(readset.values()),
                  config=result["config"], policy=result["policy"], **{field: expected[field] for field in oracle_fields if field != "release"})
    return result_summary, samples, inputs


def copy_replay(before, ref, root):
    original_binder = S.load("daily55_original_candidate_binder", HERE.parent.parent / "wave2/adopt49.py")
    scoped = FunctionType(original_binder.changes_for.__code__, original_binder.changes_for.__globals__ | {
        "TASK": TASK, "KEYS": KEYS, "SAMPLES": SAMPLES, "ROUTE": ROUTE, "CANDIDATE": CANDIDATE})
    changes = scoped(L, ref)
    transaction = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})
    control, journal = root / "ledger_copy", root / "journal_copy"
    control.mkdir()
    for name, data in before["raw"].items():
        L.durable(control / name, data)
    with L.writer(journal):
        assert H.LEDGER.S.snapshot(control) == before
        added = transaction(control, journal, before, [ref], before_replace=lambda _: None)
        after = H.LEDGER.S.snapshot(control)
        assert added == [TASK]
        replay = transaction(control, journal, after, [ref], before_replace=lambda _: None)
        assert replay == [] and H.LEDGER.S.snapshot(control) == after and not (journal / "active.json").exists()
    raw, changed = before["raw"], after["raw"]
    assert changed[L.INDEX] == raw[L.INDEX] and changed[L.EVENTS].startswith(raw[L.EVENTS])
    event_blob, = changed[L.EVENTS][len(raw[L.EVENTS]):].splitlines()
    event = json.loads(event_blob)
    assert (event["event"], event["task_id"], event["slots"], event["keys"], event["samples"], event["evidence"],
            event["provenance_route"], event["effects"]) == (S.EVENT, TASK, [TASK], KEYS, SAMPLES, ref, ROUTE, False)
    prior, final = map(json.loads, (raw[L.PROGRESS], changed[L.PROGRESS]))
    prior_axis, final_axis = prior.pop(S.AXIS), final.pop(S.AXIS)
    assert prior == final
    assert {field for field in prior_axis if prior_axis[field] != final_axis[field]} == {
        "accepted_bucket_years", "accepted_keys", "percent", "receipt"}
    assert (final_axis["accepted_bucket_years"], final_axis["accepted_keys"]) == (
        prior_axis["accepted_bucket_years"] + 1, prior_axis["accepted_keys"] + KEYS)
    wrong_ref = ref | {"sha256": "0" * 64}
    conflict = event | {"evidence": S.pin(native.RESULT)}
    conflict_line = (json.dumps(conflict, ensure_ascii=False, sort_keys=True) + "\n").encode()
    cases = [
        (changed, changed[L.EVENTS], wrong_ref, "APPROVED_CANDIDATE_PIN_MISMATCH"),
        (changed, raw[L.EVENTS] + conflict_line, ref, "BUCKET_YEAR_ALREADY_CLAIMED_BY_ANOTHER_RECEIPT"),
        (changed, changed[L.EVENTS] + event_blob + b"\n", ref, "DAILY6_LEDGER_INDEX_MISMATCH"),
    ]
    rejections = []
    for snapshot, events, input_ref, error in cases:
        trial = {"raw": snapshot | {L.EVENTS: events}}
        try:
            changes(control, trial, [input_ref])
        except ValueError as refusal:
            assert str(refusal) == error, (str(refusal), error)
            rejections.append(error)
        else:
            raise AssertionError(error)
    assert H.LEDGER.S.snapshot(control) == after
    return dict(first_added=added, first_added_keys=KEYS, repeat_added=replay, repeat_added_keys=0,
                rejections=rejections, event=event, baseline=prior_axis, projected=final_axis,
                historical_event_prefix_identical=True, other_progress_entries_identical=True,
                fiscal_index_bytes_identical=True, journal_quiescent=True,
                copy_files={name: S.pin(control / name) for name in L.NAMES},
                baseline_hashes={name: L.sha(data) for name, data in raw.items()},
                transaction_source=S.pin(Path(L.__file__)), original_posting_source=S.pin(S.ORIGINAL_POST),
                candidate_binder=S.pin(Path(original_binder.__file__)))


def main():
    before = H.raw_formal()
    position = P.official_position()
    assert position["current_earliest"] == TASK and before == H.raw_formal()
    evidence = publish(HERE / "BASELINE_54.json", dict(official_54=position["formal_54_acceptance"],
        frozen_queue=position["frozen_queue"], prior_event=position["formal_54"],
        files=position["ledger_files"], axis=position["prior_axis"], earliest=TASK))
    result_ref, result, prepared, identity, exits, pair, openers = read_control()
    summary, values, inputs = verify_products(result, identity, exits)
    product_check = publish(HERE / "INDEPENDENT_PRODUCT_READBACK.json", dict(task=TASK, result=result_ref,
        structure=summary, comparisons=values, snapshots=inputs, all_keys_independent_arithmetic=False,
        actual_vendor_timestamps_known=False, effects=False))
    candidate_ref = publish(CANDIDATE, dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION",
        provenance_route=ROUTE, task_id=TASK, keys=KEYS, samples=SAMPLES, calculate_only=True, effects=False,
        all_keys_independent_arithmetic=False, efficacy_authorized=False, identity=identity,
        canonical_key_sha256=summary["digest"], states=summary["states"], columns=summary["columns"],
        result=result_ref, outer_wait=pair["waits"]["daily"], pair=pair["result"], native_exits=exits,
        B_receipt=result["receipt"], manifest=result["ready"], partitions=result["partitions"],
        frozen=S.pin(S.FROZEN / "ALL_SCOPE_READY.json"), scheduler_exit=result["scheduler_exit"],
        prepared=prepared, pair_terminal=pair, independent_product_readback=product_check, baseline=evidence))
    private = Path(mkdtemp(prefix="replay-", dir=HERE))
    replay = copy_replay(before, candidate_ref, private)
    after_official = H.raw_formal()
    report = publish(private / "REVIEW.json", dict(status="PASS_DAILY55_ADOPTION_CANDIDATE_AND_COPY_REPLAY",
        candidate=candidate_ref, independent_product_readback=product_check, pair_terminal=pair,
        current_readonly_lock_observation=openers, private_original_transaction=replay,
        observed_formal_snapshot_identical_during_review=(before == after_official),
        formal_writes=0, production_recomputed=False, shared_lock_acquired=False, clickup_written=False,
        at=R.now()))
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
