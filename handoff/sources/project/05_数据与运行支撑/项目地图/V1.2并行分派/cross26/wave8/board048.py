"""Prepare and supervise one frozen Cross26 segment using the original continuation."""

import argparse
from copy import deepcopy
from datetime import datetime
import fcntl
from functools import partial
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import NamedTemporaryFile
from types import SimpleNamespace


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave6"))
import board032 as prior
from receipts import expected_runtime

pin, doc, now, need = prior.pin, prior.doc, prior.now, prior.require
ORIGINAL = prior.binding.C
SCOPE = "cross26.00.2016"
SEGMENT = "048_056"
TASK = f"{SCOPE}.segment.{SEGMENT}"
OFFSETS = [48, 56]
KEYS, SAMPLES = 15808, 14
OWNER = prior.FACTOR / "V1.2全量验收/cross26_wave7_2016_00_offsets048_056_run_001"
PLAN = HERE / "PREPARED_PLAN.json"
PREFLIGHT = HERE / "PREFLIGHT.json"
SLOT = HERE / "COORDINATOR_SLOT.json"
NATIVE = HERE / "native" / TASK
RESULT = HERE / "NATIVE_RESULT.json"
PAIR_HOME = prior.PARALLEL / "monthly/wave25"
PAIR_CONTROL = PAIR_HOME / "PAIR_CONTROL_V2.json"
PAIR_RELEASE = PAIR_HOME / "RELEASE_V2.json"
QUEUE_ORDER = [
    "price265_std5_v3_2010_03_192707", "fiscal162.201806.201807",
    ["other39-daily6.56.2023", "month61.36.2015"],
]


def publish(path, body):
    """Make a complete receipt visible exactly once, including across competing callers."""
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(body, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.link(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink()
    return pin(path)


def fresh_owner(owner, native):
    need(not owner.exists() and not owner.is_symlink() and not native.exists() and not native.is_symlink(),
         "OWNER_ALREADY_CLAIMED_OR_PARTIAL_REVIEW_REQUIRED")


def claim_owner(owner, native):
    fresh_owner(owner, native)
    try:
        owner.mkdir()
    except FileExistsError as error:
        raise prior.NotReady("OWNER_ALREADY_CLAIMED_OR_PARTIAL_REVIEW_REQUIRED") from error


def rebind(base, owner):
    plan = deepcopy(base)
    invocation = plan["execution_invocation"]
    paths = [str(owner / "PLAN_REF.json"), str(owner / "output")]
    invocation["plan_ref_file"], invocation["target"] = paths
    for label in ("expected_segment_argv", "expected_runtime_argv"):
        invocation[label][-2:] = paths
    need(plan | {"execution_invocation": base["execution_invocation"]} == base, "FROZEN_PLAN_DRIFT")
    return plan


def prefix():
    from_old = doc(pin(prior.WAVE5 / "RESULT.json"))["existing_completed_segments"]
    older = [(row["exact_job"], row["completion"]) for row in from_old]
    moderator = doc(pin(prior.HERE / "MODERATOR_NATIVE_032_040_ACCEPTANCE.json"))
    result = doc(moderator["new_native"])
    just_completed = dict(id="032_040", directory=str(prior.OWNER), plan=pin(prior.OWNER / "PLAN.json"),
                          offsets=[32, 40], expected_keys=15808, sample_count=21)
    need(moderator["status"] == "PASS_INDEPENDENT_032_040_AND_NO_OVERLAP"
         and moderator["segments_keys"] == 47632 and moderator["segments_state_samples"] == 75,
         "PREDECESSOR_032_040_NOT_INDEPENDENTLY_ACCEPTED")
    oldest = older + [(just_completed, result["completion"])]
    need([job["id"] for job, _ in oldest] == ["000_008", "016_024", "032_040"], "EXACT_DURABLE_PREFIX")
    return oldest


def queue_for(prefix_rows, candidate_job, request, gold):
    return dict(scope=SCOPE, request=request, gold=gold, full_output_endpoints=252,
                jobs=[job for job, _ in prefix_rows] + [candidate_job],
                validated_prefix_groups=[], original_failed_prefix_reused=False, formal_credit=0)


def validate_prefix(queue, rows):
    proofs = []
    for job, completion in rows:
        need(pin(Path(job["directory"]) / "COMPLETED.json") == completion, "DURABLE_PREFIX_RECEIPT_CHANGED")
        item = doc(completion)["validated_group"]
        proof = ORIGINAL.validated_job(queue, job, item)
        report = doc(proof["partial_check"])
        need(report["states"] == {"HELD":job["expected_keys"]} and report["differences"] == 0
             and not report["complete"], "DURABLE_PREFIX_VALIDATION_DRIFT")
        need(all(pin(Path(ref["path"])) == ref for ref in proof["pairs"]), "DURABLE_PREFIX_PAYLOAD_DRIFT")
        proofs.append((item, proof))
    need([offset for _, proof in proofs for offset in proof["offsets"]] == list(range(0, 48, 8)),
         "DURABLE_PREFIX_OVERLAP_OR_GAP")
    return proofs


def current_plan():
    source = doc(pin(HERE.parent / "wave7/NEXT_SCOPE_READBACK.json"))["next_2016_state_candidate"]
    original = doc(source["frozen_plan"])
    plan = rebind(original, OWNER)
    closure = doc(pin(prior.PLAN))
    request, gold, capsule = prior.context(plan)
    need(OWNER.is_relative_to(prior.FACTOR) and OWNER.resolve() == OWNER, "EXACT_ORIGINAL_BOARD_ADDRESS")
    need(plan["scope"]["year"] == "2016" and plan["scope"]["bucket"] == 0 and plan["offsets"] == OFFSETS
         and plan["expected_keys"] == KEYS and len(plan["prespecified_sample_keys"]) == SAMPLES
         and plan["source_pins"] == closure["source_pins"] and len(plan["source_pins"]) == 204
         and request["scope"] == gold["scope"] == plan["scope"] and capsule["request"] == plan["request"]
         and len({row["source_id"] for row in request["sources"]}) == 26, "EXACT_FROZEN_CROSS26_SCOPE")
    membership = set(map(tuple, plan["prespecified_sample_keys"]))
    states = {tuple(row["key"]): row["state"] for row in gold["values"] if row["key"][0] in plan["selected_endpoint_dates"]}
    need(set(states) == membership and set(states.values()) == {"HELD"}, "EXACT_FIXED_STATES")
    need(all(source["unknown_by_date"][day] > 0 for day in plan["selected_endpoint_dates"])
         and capsule["actual_available_at"] is capsule["actual_published_at"] is None,
         "QUALIFICATION_OR_CLOCK_CONTRACT_CHANGED")
    prior.segment_invocation(original, source["frozen_plan"])
    invocation = plan["execution_invocation"]
    expected_runtime(invocation["expected_segment_argv"], invocation)
    return plan, request, source


def job(plan_ref, owner=OWNER):
    return dict(id=SEGMENT, directory=str(owner), plan=plan_ref, offsets=OFFSETS, expected_keys=KEYS,
                sample_count=SAMPLES)


def native_continuation(root, owner):
    """Original segment selection and native phases with an atomic final receipt."""
    def persist(path, body):
        need(path == owner / "COMPLETED.json", "ONLY_NEW_OWNER_MAY_PUBLISH")
        return publish(path, body)

    return ORIGINAL.reuse(ORIGINAL.run_segments, dict(
        H=root, original=SimpleNamespace(job=prior.binding.job), save=persist))


def selected_supervisor(lease):
    factory = ORIGINAL.reuse(ORIGINAL.supervisor_factory, {"H":HERE})
    native = factory(prior.RELEASE)
    native.subprocess = SimpleNamespace(**vars(subprocess))
    native.subprocess.Popen = partial(subprocess.Popen, pass_fds=(lease.fileno(),))

    class ExactPhase:
        def __init__(self):
            self.EXACT_ARGV = None
            self.phases = []

        def phase(self, task, phase):
            need(task == TASK and (self.phases + [phase]) in (["compute"], ["compute","check"]),
                 "NO_OLD_PREFIX_OR_OUT_OF_SCOPE_NATIVE_LAUNCH")
            plan = doc(pin(OWNER / "PLAN.json"))
            argv = (prior.segment_invocation(plan, pin(OWNER / "PLAN.json")) if phase == "compute"
                    else prior.program_contract(doc(pin(OWNER / "VALIDATION_PLAN.json")),
                                                pin(OWNER / "VALIDATION_PLAN.json")))
            need(self.EXACT_ARGV == argv, "EXACT_NATIVE_ARGV")
            self.phases.append(phase)
            native.EXACT_ARGV = argv
            return native.phase(task, phase)

    return ExactPhase()


def slot_header(slot, moment, prepared):
    need(slot.get("issuer_chat") == prior.COORDINATOR
         and slot.get("decision") == "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE", "WRONG_COORDINATOR_ROLE_OR_DECISION")
    need(slot.get("task") == TASK and slot.get("output_owner") == str(OWNER)
         and slot.get("prepared_plan") == prepared and slot.get("launcher") == pin(Path(__file__))
         and slot.get("queue_order") == QUEUE_ORDER, "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE")
    start, end = [datetime.fromisoformat(slot[key]) for key in ("start_at", "end_at")]
    need(start.tzinfo is not None and end.tzinfo is not None and start <= moment < end, "OUTSIDE_EXACT_SLOT")
    return start


def authorize(expected_sha):
    need(expected_sha and SLOT.is_file(), "COORDINATOR_SLOT_MISSING")
    need(SLOT.resolve() == SLOT and pin(SLOT)["sha256"] == expected_sha, "COORDINATOR_SLOT_HASH_MISMATCH")
    slot = doc(pin(SLOT))
    start = slot_header(slot, datetime.fromisoformat(now()), pin(PLAN))
    live = prior.lock_state()
    from pair_predecessor import validate
    prior_close = validate(slot, live)
    need(prior_close <= start, "PRIOR_PAIR_RELEASE_AFTER_SLOT_START")
    return live


def prepare(write):
    fresh_owner(OWNER, NATIVE)
    plan, request, source = current_plan()
    prefix_rows = prefix()
    queue = queue_for(prefix_rows, job(None), plan["request"], plan["gold"])
    proofs = validate_prefix(queue, prefix_rows)
    files = [item for _, proof in proofs for item in proof["pairs"]]
    budget = prior.full_scope_output_budget(request, files)
    need(shutil.disk_usage(OWNER.parent).free >= request["caps"]["disk_floor"] + request["caps"]["output_bytes"],
         "FROZEN_DISK_FLOOR")
    state = prior.reconcile(prior.S.snapshot(prior.OFFICIAL))[0][prior.AXIS]
    need(SCOPE not in state["accepted_scopes"], "WHOLE_SCOPE_ALREADY_ACCEPTED")
    lock = prior.lock_state()
    report = dict(status="ORIGINAL_CONTINUATION_PREFLIGHT_ONLY", at=now(), task=TASK, owner=str(OWNER),
                  source=source, durable_prefix=[dict(job=j, completion=c) for j,c in prefix_rows],
                  prefix_keys=sum(proof["keys"] for _,proof in proofs), prefix_state_samples=75,
                  native_program=plan["execution_invocation"]["program"], producer_argv=plan["execution_invocation"]["expected_segment_argv"],
                  original_scheduler=pin(Path(ORIGINAL.__file__)), prefix_output_budget=budget,
                  existing_lock=lock, queue_order=QUEUE_ORDER, paired_contract=pin(PAIR_CONTROL),
                  paired_release=pin(PAIR_RELEASE), scope_posted=False, slot_present=SLOT.exists(),
                  shared_lock_attempted=False, production_started=False)
    if write:
        need(not PLAN.exists() and not PREFLIGHT.exists(), "PREFLIGHT_PLAN_ALREADY_SEALED")
        report["prepared_plan"] = publish(PLAN, plan)
        publish(PREFLIGHT, report)
    else:
        need(doc(pin(PLAN)) == plan, "SEALED_PLAN_DRIFT")
        report["prepared_plan"] = pin(PLAN)
    return report


def checked_result(queue, prior_rows):
    item = doc(pin(OWNER / "COMPLETED.json"))["validated_group"]
    chosen = queue["jobs"][-1]
    proof = ORIGINAL.validated_job(queue, chosen, item)
    report = doc(proof["partial_check"])
    need(proof["offsets"] == OFFSETS and report["states"] == {"HELD":KEYS}
         and report["differences"] == 0 and report["independent_samples"] == SAMPLES
         and not report["complete"] and not proof["all_key_arithmetic"], "EXACT_STATE_ONLY_B_MISMATCH")
    need(all(pin(Path(ref["path"])) == ref for ref in proof["pairs"]), "NEW_PAYLOAD_DRIFT")
    validate_prefix(queue, prior_rows)
    return dict(completion=pin(OWNER / "COMPLETED.json"), comparison=proof["partial_check"], files=proof["pairs"],
                native_terminals=dict(compute=[proof["exit"]], check=[item["check_exit"]]),
                keys=KEYS, states={"HELD":KEYS}, fixed_state_samples=SAMPLES, finite_numeric_samples=0,
                isolated_combined_keys=47632 + KEYS, isolated_combined_state_samples=75 + SAMPLES,
                formal_credit=0, whole_year_complete=False)


def review():
    need(RESULT.is_file(), "ACTUAL_NATIVE_TERMINAL_PENDING")
    result = doc(pin(RESULT))
    queue = doc(result["queue"])
    corroborated = checked_result(queue, prefix())
    need(all(result[k] == value for k,value in corroborated.items())
         and doc(pin(OWNER / "PLAN.json")) == doc(pin(PLAN)), "TERMINAL_EVIDENCE_DRIFT")
    prior.verify_completion(dict(completion_evidence=pin(RESULT), native_terminals=result["native_terminals"]))
    acquired = doc(result["acquisition"])
    leaving = doc(result["leaving"])
    live = prior.lock_state()
    need(leaving["acquisition"] == result["acquisition"] and acquired["pid"] == leaving["pid"]
         and all(acquired[k] == leaving[k] == live[k] for k in ("device","inode"))
         and prior.process_identity(acquired["pid"]) != tuple(acquired["identity"])
         and acquired["pid"] not in live["observed_open_pids"], "ACTUAL_DESCRIPTOR_RELEASE_NOT_PROVED")
    return dict(status="ISOLATED_NATIVE_SEGMENT_ADOPTION_CANDIDATE", original_result=pin(RESULT),
                current_lock=live, remaining_segments=12, remaining_keys=192400,
                remaining_state_samples=223, strict_rank_or_finite_satisfied=False, **corroborated)


def run(expected_sha):
    live = authorize(expected_sha)
    need(not live["observed_open_pids"], "SHARED_OWNER_PRESENT")
    prepared = prepare(False)
    prefix_rows = prefix()
    plan = doc(pin(PLAN))
    for variable in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "VECLIB_MAXIMUM_THREADS",
                     "NUMEXPR_NUM_THREADS", "ARROW_NUM_THREADS"):
        os.environ[variable] = "2"
    with prior.LOCK.open("rb") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise prior.NotReady("SHARED_HEAVY_LOCK_BUSY") from error
        latest = authorize(expected_sha)
        stat = os.fstat(lease.fileno())
        need((stat.st_dev, stat.st_ino) == (latest["device"], latest["inode"])
             and set(latest["observed_open_pids"]) == {os.getpid()}, "LOCK_IDENTITY_OR_OWNER_CHANGED")
        claim_owner(OWNER, NATIVE)
        acquired = publish(HERE / "LOCK_ACQUIRED.json", dict(at=now(), task=TASK, pid=os.getpid(),
            identity=prior.process_identity(os.getpid()), device=stat.st_dev, inode=stat.st_ino,
            descriptor=lease.fileno(), slot=pin(SLOT), prepared_plan=prepared["prepared_plan"],
            launcher=pin(Path(__file__)), argv=list(sys.orig_argv)))
        try:
            plan_ref = publish(OWNER / "PLAN.json", plan)
            publish(OWNER / "PLAN_REF.json", plan_ref)
            queue = queue_for(prefix_rows, job(plan_ref), plan["request"], plan["gold"])
            validate_prefix(queue, prefix_rows)
            queue_ref = publish(OWNER / "CONTINUATION_QUEUE.json", queue)
            selection = dict(scope=SCOPE, scope_queue=queue_ref, allowed_segments=[row["id"] for row in queue["jobs"]])
            supervisor = selected_supervisor(lease)
            native_continuation(HERE, OWNER)(selection, supervisor)
            need(supervisor.phases == ["compute","check"], "MISSING_ACTUAL_NATIVE_PHASE")
            result = checked_result(queue, prefix_rows)
        except BaseException as error:
            publish(HERE / "ATTEMPT_FAILURE.json", dict(at=now(), task=TASK, error=repr(error), auto_retry=False))
            raise
        finally:
            leaving = publish(HERE / "LEAVING_LOCK.json", dict(at=now(), pid=os.getpid(),
                              device=stat.st_dev, inode=stat.st_ino, acquisition=acquired))
    after = prior.lock_state()
    need(os.getpid() not in after["observed_open_pids"]
         and (after["device"],after["inode"]) == (stat.st_dev,stat.st_ino), "ORIGINAL_LOCK_RELEASE_NOT_OBSERVED")
    result.update(status="NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED", task=TASK, acquisition=acquired,
                  leaving=leaving, lock_after=after, owner=str(OWNER), queue=queue_ref, formal_writes=0)
    publish(RESULT, result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "preflight", "run", "review"))
    parser.add_argument("--slot-sha256")
    args = parser.parse_args()
    try:
        if args.action == "run":
            result = run(args.slot_sha256)
        elif args.action == "review":
            result = review()
        else:
            result = prepare(args.action == "prepare")
    except (prior.NotReady, OSError, ValueError, KeyError, RuntimeError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED", error=str(error)), ensure_ascii=False))
        return 1 if OWNER.exists() and (HERE / "ATTEMPT_FAILURE.json").exists() else 75
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
