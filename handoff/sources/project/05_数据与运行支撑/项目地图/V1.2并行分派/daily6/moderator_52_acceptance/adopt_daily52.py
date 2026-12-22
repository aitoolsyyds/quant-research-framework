"""Verify and sign the completed 52/2023 batch through the original ledger."""
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave7"))
import handoff52 as prior

S, L, LEDGER = prior.S, prior.L, prior.LEDGER
RUN = prior.BOARD_OWNER
TASK = prior.TASK
KEYS, SAMPLES = 71598, 72
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
CANDIDATE = HERE / "CANDIDATE_52_2023.json"
CHECKED = HERE / "INDEPENDENT_READBACK_AND_REHEARSAL.json"
BOARD = HERE.parents[1]
PAIR = BOARD / "monthly/wave17/controller_runs/controller_20261208_1316"


def collect():
    frozen = prior.frozen_input()
    batch = RUN / "state/attempts" / TASK
    native = {}
    for phase in ("compute", "check"):
        path = batch / f"{phase}-001/exit.json"
        terminal = S.read(path)
        assert terminal["native_exit"] == terminal["supervisor_exit"] == 0
        assert terminal["phase"] == phase and terminal["reason"] is None
        assert not terminal["reconciled_orphan"]
        S.verify_pins(terminal["proofs"].values())
        native[phase] = S.pin(path)

    final_plan_path = HERE.parent / "wave8/FINAL_BOARD_PLAN.json"
    final_plan = S.read(final_plan_path)
    assert final_plan["task"] == TASK and final_plan["board"] == str(RUN)
    S.verify_pins([final_plan[k] for k in ("config", "policy", "native_plan", "native_exit")])
    for references in final_plan["native_preparation"].values():
        S.verify_pins(references)
    oracle = S.read(RUN / "ORACLE_ROOT_ACCEPTANCE.json")
    assert oracle["task"] == TASK and oracle["keys"] == KEYS and oracle["samples"] == SAMPLES
    S.verify_pins([oracle["candidate"], oracle["projection"], *oracle["native"]])
    result = S.read(PAIR / "RESULT.json")
    day = S.read(PAIR / "daily.exit.json")
    day_launch = S.read(PAIR / "daily.launch.json")
    prepare = result["process_waited"]["daily_prepare"]
    assert prepare["native_exit"] == 0
    S.verify_pins([prepare["launch"], prepare["stdout"], prepare["stderr"], final_plan["scheduler"]])
    prepared_command = S.read(Path(prepare["stdout"]["path"]))
    assert {key: value for key, value in prepared_command.items() if key != "inherited_scheduler_argv"} == final_plan
    assert day == result["process_waited"]["lanes"]["daily"] and day["native_exit"] == 0
    assert day_launch["pid"] == day["pid"] and day_launch["argv"] == prepared_command["inherited_scheduler_argv"]
    assert result["lease"]["controller"]["controller_fd_closed"]
    assert result["lease"]["preclose_drain"]["all_other_openers_gone"]
    S.verify_pins([day["launch"], day["stdout"], day["stderr"]])

    check_path = batch / "check-001/receipt.json"
    check = S.read(check_path)
    manifest_path = RUN / "outputs/real_first/RESULT_READY.json"
    manifest = S.read(manifest_path)
    assert check["status"] == "passed" and check["complete"] and check["task_id"] == TASK
    assert check["task_identity"] == final_plan["identity"] and not check["efficacy_authorized"]
    assert check["observed"]["counts"] == {
        "structure": dict(checked=KEYS, expected=KEYS, differences=0, mode="full"),
        "numeric": dict(checked=SAMPLES, expected=SAMPLES, differences=0, mode="prespecified_sample"),
    }
    S.verify_pins(check["observed"]["pins"])
    assert check["artifacts"] == [dict(path=str(manifest_path), sha256=S.pin(manifest_path)["sha256"])]
    assert manifest["pid"] == S.read(Path(native["compute"]["path"]))["adapter_pid"]
    assert manifest["keys"] == KEYS and manifest["scope"] == check["scope"]["serial"] == frozen["scope"]
    assert manifest["origin"] == "REAL" and not manifest["effects"]
    assert manifest["version"] == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"

    row_columns = ("period_id", "native_security_id", "source_id", "component_id")
    seen, partitions = set(), set()
    states, digest = Counter(), sha256()
    for part in manifest["partitions"]:
        assert part["native"] not in partitions
        partitions.add(part["native"])
        path = Path(part["pin"]["path"])
        assert path.parent == manifest_path.parent
        S.match(part["pin"])
        count = 0
        with gzip.open(path, "rt") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[name] for name in row_columns)
                assert key not in seen and key[1] == part["native"]
                assert row["origin"] == "REAL" and not row["effects"]
                seen.add(key)
                states[row["state"]] += 1
                digest.update((json.dumps(key, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n").encode())
                count += 1
        assert count == part["keys"]
    assert len(seen) == KEYS and digest.hexdigest() == manifest["canonical_key_sha256"]
    assert states == manifest["states"] == check["observed"]["states"]
    return dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE,
                task_id=TASK, keys=KEYS, samples=SAMPLES, identity=check["task_identity"],
                calculate_only=True, effects=False, efficacy_authorized=False, all_keys_independent_arithmetic=False,
                canonical_key_sha256=digest.hexdigest(), states=dict(states),
                frozen=frozen, original_native=native, manifest=S.pin(manifest_path),
                partitions=[part["pin"] for part in manifest["partitions"]],
                B_receipt=S.pin(check_path), original_scheduler=S.pin(PAIR / "daily.exit.json"),
                controller=S.pin(PAIR / "RESULT.json"), final_plan=S.pin(final_plan_path))


def transaction_tools(ref):
    sys.path.insert(0, str(HERE.parent / "wave2"))
    import adopt49

    scoped = adopt49.__dict__ | dict(HERE=HERE, TASK=TASK, KEYS=KEYS, SAMPLES=SAMPLES,
                                   ROUTE=ROUTE, CANDIDATE=CANDIDATE)
    changes = FunctionType(adopt49.changes_for.__code__, scoped)
    scoped["changes_for"] = changes
    rehearse = FunctionType(adopt49.rehearse.__code__, scoped)
    commit = FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes(L, ref)})
    return rehearse, commit


def main():
    evidence = collect()
    if CANDIDATE.exists():
        assert S.read(CANDIDATE) == evidence
    else:
        with CANDIDATE.open("x") as stream:
            json.dump(evidence, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    ref = S.pin(CANDIDATE)
    rehearse, commit = transaction_tools(ref)
    if sys.argv[1:] == ["rehearse"]:
        rehearsal = rehearse(ref)
        with CHECKED.open("x") as stream:
            json.dump(rehearsal, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(json.dumps(S.pin(CHECKED)))
        return

    assert sys.argv[1:] == ["post"]
    rehearsal = S.read(CHECKED)
    assert rehearsal["candidate"] == ref and all(t["recovered"] == [TASK] for t in rehearsal["trials"])
    official_file = HERE / "FORMAL_ACCEPTANCE_52_2023.json"
    with L.writer(LEDGER.S.WORK):
        L.recover(S.CTL, LEDGER.S.WORK)
        before = LEDGER.S.snapshot(S.CTL)
        sequence = prior.assess(before, S.pin(prior.W.CANDIDATE))
        assert sequence["current_earliest"] == TASK or sequence["formal_52"]["evidence"] == ref
        added = commit(S.CTL, LEDGER.S.WORK, before, [ref], before_replace=lambda _: None)
        final = LEDGER.S.snapshot(S.CTL)
        assert commit(S.CTL, LEDGER.S.WORK, final, [ref], before_replace=lambda _: None) == []
        assert LEDGER.S.snapshot(S.CTL) == final
        assert final["raw"][L.INDEX] == before["raw"][L.INDEX]
        old, current = (json.loads(s["raw"][L.PROGRESS]) for s in (before, final))
        axis, before_axis = current.pop(S.AXIS), old.pop(S.AXIS)
        assert current == old
        assert axis["accepted_keys"] == before_axis["accepted_keys"] + len(added) * KEYS
        assert axis["accepted_bucket_years"] == before_axis["accepted_bucket_years"] + len(added)
        event, = [v for raw in final["raw"][L.EVENTS].splitlines()
                  if (v := json.loads(raw)).get("task_id") == TASK]
        assert event["evidence"] == ref and event["samples"] == SAMPLES
        if not official_file.exists():
            with official_file.open("x") as stream:
                json.dump(dict(status="PASS_DAILY6_52_2023_OFFICIAL", candidate=ref, prior_rehearsal=S.pin(CHECKED),
                               progress=axis, event=event, repeat_added=0, other_axes_and_fiscal_index_unchanged=True,
                               ledger_pins={name: S.pin(S.CTL / name) for name in L.NAMES}),
                          stream, ensure_ascii=False, indent=2)
                stream.write("\n")
        assert S.read(official_file)["event"] == event
    print(json.dumps(dict(added=added, bucket_years=axis["accepted_bucket_years"], keys=axis["accepted_keys"],
                          receipt=S.pin(official_file)), ensure_ascii=False))


if __name__ == "__main__":
    main()
