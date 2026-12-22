"""Independently prove the next daily6 frozen plan without scheduling production."""
from collections import Counter
import gzip
from hashlib import sha256
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave8")))
import pair_day52 as D

H, W, S, R = D.H, D.W, D.S, D.H.R
PRIOR = H.TASK
TASK = "other39-daily6.53.2023"
FROZEN = S.FROZEN / TASK / "execution_v1"
BOARD = S.BOARD / "V1.2全量验收/daily6_wave9_53_2023_run_001"
COORD = S.PARALLEL / "monthly/wave17/controller_runs/controller_20261208_1316"


def write(path, body):
    assert path.resolve() == path and path.is_relative_to(HERE)
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def read_52():
    result = S.read(COORD/"RESULT.json")
    daily_path = COORD/"daily.exit.json"
    daily = S.read(daily_path)
    assert daily == result["process_waited"]["lanes"]["daily"]
    assert daily["source"] == "OWN_SUBPROCESS_WAIT" and daily["native_exit"] == 0
    S.verify_pins([daily[name] for name in ("launch", "stdout", "stderr")])
    release = result["lease"]
    lock = W.checked(release["controller"]["actual_acquisition"])
    assert release["controller"]["controller_fd_closed"] and release["preclose_drain"]["all_other_openers_gone"]
    assert lock["path"] == str(R.LOCK) and W.same_ident(lock, R.LOCK.stat())
    assert release["preclose_drain"]["other_openers"] == [] and not result["formal_ledger_written"]
    final = S.read(D.FINAL)
    assert final["task"] == PRIOR and final["board"] == str(H.BOARD_OWNER)
    S.verify_pins([final[key] for key in ("config", "policy", "native_plan", "native_exit")])
    native_plan = W.checked(final["native_plan"])
    assert W.checked(final["native_exit"])["native_exit"] == 0
    job, = native_plan["tasks"]
    assert job["id"] == PRIOR and job["identity"] == final["identity"]
    prep = result["process_waited"]["daily_prepare"]
    launch = W.checked(daily["launch"])
    prepared = W.checked(prep["stdout"])
    assert launch["argv"] == prepared["inherited_scheduler_argv"]
    assert prepared["config"] == final["config"] and prepared["policy"] == final["policy"]
    outputs = H.BOARD_OWNER/"outputs/real_first"
    ready_path = outputs/"RESULT_READY.json"
    ready = S.read(ready_path)
    assert ready["origin"] == "REAL" and ready["version"] == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
    assert ready["keys"] == 71598 and len(ready["partitions"]) == 51
    assert (ready["scope"]["bucket"], ready["scope"]["year"]) == (52, "2023")
    attempt_root = H.BOARD_OWNER/"state/attempts"/PRIOR
    worker_refs = {}
    for phase in ("compute", "check"):
        path = attempt_root/f"{phase}-001/exit.json"
        body = S.read(path)
        assert body["phase"] == phase and body["native_exit"] == body["supervisor_exit"] == 0
        assert not body["reconciled_orphan"] and body["reason"] is None
        S.verify_pins(body["proofs"].values())
        worker_refs[phase] = S.pin(path)
    accepted = result["process_waited"]["successful_business_receipts"]["daily"]
    assert accepted["phases"] == worker_refs
    b_path = attempt_root/"check-001/receipt.json"
    receipt = S.read(b_path)
    assert accepted["receipt"] == S.pin(b_path) and receipt["task_identity"] == final["identity"]
    assert receipt["status"] == "passed" and receipt["complete"] and receipt["task_id"] == PRIOR
    assert receipt["observed"]["counts"] == {
        "structure": dict(checked=71598, expected=71598, differences=0, mode="full"),
        "numeric": dict(checked=72, expected=72, differences=0, mode="prespecified_sample"),
    }
    S.verify_pins(receipt["observed"]["pins"])
    assert {Path(part["pin"]["path"]) for part in ready["partitions"]} == set(outputs.glob("native=*.jsonl.gz"))
    keys, digest = set(), sha256()
    columns = ("period_id", "native_security_id", "source_id", "component_id")
    for part in ready["partitions"]:
        S.match(part["pin"])
        with gzip.open(part["pin"]["path"], "rt") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[name] for name in columns)
                assert key not in keys and key[1] == part["native"] and row["origin"] == "REAL"
                keys.add(key)
                digest.update((json.dumps(key, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
    assert len(keys) == 71598 and digest.hexdigest() == ready["canonical_key_sha256"]
    return dict(scope=PRIOR, key_count=len(keys), B_samples=72, differences=0, original_exits=worker_refs,
                board_plan=S.pin(D.FINAL), ready=S.pin(ready_path), daily_wait=S.pin(daily_path),
                release_record=S.pin(COORD/"RESULT.json"), B=S.pin(b_path),
                paired_month_outer_native_exit=result["process_waited"]["lanes"]["month"]["native_exit"])


def scope_from_formal():
    snapshot = H.raw_formal()
    base = H.assess(snapshot, S.pin(W.CANDIDATE))
    assert base["formal_51"], "DAILY51_FORMAL_PREDECESSOR_MISSING"
    book = {event["task_id"]: event for event in map(json.loads, snapshot["raw"][H.L.EVENTS].splitlines())
            if event.get("event") == S.EVENT}
    queue = S.read(H.QUEUE/"QUEUE.json")["tasks"]
    prior_position = queue.index(PRIOR)
    next_task = next(task for task in queue[prior_position+1:] if task not in book)
    assert next_task == TASK, "NEXT_FROZEN_SCOPE_CHANGED"
    formal = book.get(PRIOR)
    if formal:
        assert (formal["keys"], formal["samples"], formal["slots"]) == (71598, 72, [PRIOR])
        S.match(formal["evidence"])
    else:
        assert base["current_earliest"] == PRIOR
    return dict(current_earliest=base["current_earliest"], first_unbooked_after_52=next_task,
                axis=base["axis"], formal_52=formal, required_before_production=formal is None,
                frozen_queue=S.pin(H.QUEUE/"QUEUE.json"), paused_progress=S.pin(H.QUEUE/"PROGRESS.json"),
                historical_position=queue.index(next_task), missing_keys=base["missing_keys"],
                missing_bucket_years=base["missing_bucket_years"])


def read_53_input():
    row = H.frozen_matrix()[TASK]
    ready_path, project_path = FROZEN/"READY.json", FROZEN/"PROJECTION_SCOPE.json"
    ready, project = map(S.read, (ready_path, project_path))
    scope, plan, samples = (W.checked(ref) for ref in (row["scope"], ready["first_bucket_plan"], ready["sample_plan"]))
    assert (row["bucket"], row["year"], row["keys"], row["samples"]) == (53, "2023", 74466, 72)
    assert row["special_open_input_required"] is False and plan["scope"] == ready["scope"]
    assert row["keys"] == ready["full_keys"] == plan["output_keys"] == scope["keys"]
    assert (project["plan"], project["samples"]) == (ready["first_bucket_plan"], ready["sample_plan"])
    assert samples["sample_count"] == 72 and samples["samples"] == scope["samples"]
    keys = [tuple(item["key"]) for item in samples["samples"]]
    assert len(set(keys)) == 72 and Counter(key[2] for key in keys) == {source: 12 for source in S.SOURCES}
    oracle = S.load("daily53_original_oracle_binding", S.FROZEN/"oracle_job.py")
    materializer, _ = oracle.bind(FROZEN)
    _, _, independent, observed = materializer.preflight()
    assert independent == samples and sum(len(r["windows"]) for r in observed["observations"].values()) == 1311
    assert plan["exact_candidate_frame_count"] == 1311 and len(plan["parts"]) == 12
    check = S.validate_input(row | {"plan": ready["first_bucket_plan"]}, hash_cache=True)
    refs = [S.pin(ready_path), S.pin(project_path), row["scope"], ready["first_bucket_plan"],
            ready["sample_plan"], ready["targets"]]
    S.verify_pins(refs + list(project["code"].values()))
    return dict(task=TASK, keys=row["keys"], samples=row["samples"], frozen_references=refs, parts=plan["parts"],
                checked_input=check, window_frames=1311, caps=plan["caps"],
                logical_input_bytes=plan["logical_encoded_bytes"], prepared_bytes_cap=plan["prepared_encoded_cap"],
                sample_tolerance=samples["tolerance"], cases_per_source=dict(Counter(key[2] for key in keys)))


def scoped_helper(function):
    return FunctionType(function.__code__, function.__globals__ | {
        "HERE": HERE, "TASK": TASK, "FROZEN": FROZEN, "BOARD_OWNER": BOARD, "write": write,
    })


def formal_native_binding(official, prior):
    formal = official["formal_52"]
    if not formal:
        return None
    acceptance_path = HERE.parent/"moderator_52_acceptance/FORMAL_ACCEPTANCE_52_2023.json"
    accepted = S.read(acceptance_path)
    candidate = W.checked(formal["evidence"])
    assert accepted["status"] == "PASS_DAILY6_52_2023_OFFICIAL" and accepted["repeat_added"] == 0
    assert accepted["event"] == formal and accepted["candidate"] == formal["evidence"]
    assert candidate["task_id"] == PRIOR and candidate["final_plan"] == prior["board_plan"]
    assert candidate["B_receipt"] == prior["B"] and candidate["manifest"] == prior["ready"]
    assert candidate["original_scheduler"] == prior["daily_wait"]
    return S.pin(acceptance_path)


def search_scope_products():
    scan = subprocess.run(["rg", "--files", "--hidden", "--no-ignore", "-g", "RESULT_READY.json", "-g", "SEGMENT_READY.json",
                           "-g", "!**/.venv*/**", str(S.BOARD), str(S.PARALLEL)],
                          check=True, capture_output=True, text=True)
    found = []
    for line in scan.stdout.splitlines():
        path = Path(line)
        body = S.read(path)
        scope = body.get("scope")
        exact_scope = isinstance(scope, dict) and (scope.get("bucket"), scope.get("year")) == (53, "2023")
        daily = body.get("version") == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1" and body.get("origin") == "REAL"
        if any(body.get(key) == TASK for key in ("task", "task_id", "scope_id")) or (daily and exact_scope):
            found.append(S.pin(path))
    return dict(found=found, historical_owner_exists=S.owned_native(TASK).exists(), proposed_board_exists=BOARD.exists(),
                frozen_generated=[name for name in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "EXPECTED_READY.json")
                                  if (FROZEN/name).exists()],
                ready_or_segment_metadata_checked=len(scan.stdout.splitlines()))


def queue_and_resources(frozen):
    shared = R.LOCK.stat()
    holders = R.process_snapshot()
    fiscal = S.PARALLEL/"fiscal/wave12/run-001/compute.identity.json"
    identity = S.read(fiscal)
    assert W.same_ident(identity, shared, "inherited_lock_device", "inherited_lock_inode")
    paused = subprocess.run(["ps", "-p", "60892,70201", "-o", "pid=,ppid=,stat=,command="],
                            capture_output=True, text=True, check=False)
    source = S.load("daily53_original_resource_probe", S.PIPE/"scheduler_v2/processes.py")
    caps = frozen["caps"]
    available = source.memory_available()
    free = shutil.disk_usage(BOARD.parent).free
    return dict(fiscal_compute_identity=S.pin(fiscal), fiscal_is_currently_observed={
                identity["pid"], identity["ppid"]}.issubset(map(int, holders["openers"])),
                common_lock_observation=dict(device=shared.st_dev, inode=shared.st_ino, **holders),
                old_paused_processes=paused.stdout.splitlines(), disk_free_bytes=free, memory_available_bytes=available,
                rss_cap=caps["rss_bytes"], threads_cap=caps["threads"], output_cap=caps["output_bytes"],
                disk_floor=caps["min_free_disk_bytes"],
                fits_at_readback=available >= caps["rss_bytes"] and free >= caps["min_free_disk_bytes"]+caps["output_bytes"],
                admission_requires_fresh_order_and_resources=True)


def main():
    before = scope_from_formal()
    prior = read_52()
    frozen = read_53_input()
    products = search_scope_products()
    assert not any(products[key] for key in ("found", "historical_owner_exists", "proposed_board_exists", "frozen_generated"))
    owners = sorted(str(p) for p in S.BOARD.glob("**/daily6*53*2023*") if p.is_dir())
    assert not owners, owners
    sandbox = Path(mkdtemp(prefix="daily53-control-", dir=HERE))/"owner"
    native = scoped_helper(H.preflight_control)(sandbox, frozen, isolated=True)
    actual, = native["dry_runs"]["exact_registry"]["body"]["tasks"]
    assert actual["id"] == TASK and actual["resume_policy"] == "fresh_only"
    checked_config = W.checked(native["config"])
    assert checked_config["tasks"][0]["max_attempts"] == 1
    assert not (sandbox/"state").exists() and not (sandbox/"outputs").exists() and not BOARD.exists()
    after = scope_from_formal()
    assert before["first_unbooked_after_52"] == after["first_unbooked_after_52"] == TASK
    posture = queue_and_resources(frozen)
    plan_argv = R.command(Path(native["config"]["path"]), Path(native["exact_policy"]["path"]), "plan")
    future = R.command(BOARD/"config.control-plan.json", BOARD/"policy.json", "plan")
    controller_binding = formal_native_binding(after, prior)
    report = dict(at=R.now(), status="DAILY53_EXACT_FROZEN_CONTROL_PLAN_PREFLIGHT_PASSED",
                  task=TASK, prior_native=prior, official_at_start=before, official_at_end=after,
                  prior_formal_native_binding=controller_binding,
                  input=frozen, only_sandbox_owner=str(sandbox), expected_real_board=str(BOARD),
                  products=products, old_scope_owner_absent=True, evidence=native, resources=posture,
                  next_native_replay_argv=plan_argv, future_control_plan_argv_after_separate_board_registration=future,
                  no_board_created=True, real_market_decoded=False, shared_lock_acquisition_attempted=False,
                  production_started=False, formal_writes=0)
    path = HERE/"DAILY53_PREFLIGHT.json"
    if path.exists():
        path = sandbox.parent/path.name
    write(path, report)
    print(json.dumps(S.pin(path), ensure_ascii=False))


if __name__ == "__main__":
    main()
