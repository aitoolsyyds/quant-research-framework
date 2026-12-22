"""Accept 53 native evidence and dry-run only the next frozen daily6 control plan."""
import gzip
from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave10")))
import launch53 as launch

Q, H, W, S, R = launch.Q, launch.Q.H, launch.W, launch.S, launch.R
TASK = launch.TASK
NEXT = "other39-daily6.54.2023"
FROZEN = S.FROZEN / NEXT / "execution_v1"
BOARD = S.BOARD / "V1.2全量验收/daily6_wave11_54_2023_run_001"
CANDIDATE = HERE / "CANDIDATE_53_2023.json"
ROUTE = W.ROUTE


def write(path, body):
    assert path.resolve() == path and path.is_relative_to(HERE)
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def verify_output(ready):
    keys, digest, counts = set(), sha256(), Counter()
    columns = ("period_id", "native_security_id", "source_id", "component_id")
    shapes = Counter()
    for part in ready["partitions"]:
        count = 0
        S.match(part["pin"])
        with gzip.open(part["pin"]["path"], "rt") as stream:
            for line in stream:
                row = json.loads(line)
                key = tuple(row[k] for k in columns)
                assert key not in keys and key[1] == part["native"] and row["origin"] == "REAL" and not row["effects"]
                keys.add(key)
                digest.update((json.dumps(key, ensure_ascii=False, separators=(",", ":")) + "\n").encode())
                shapes[tuple(sorted(row))] += 1
                counts[row["state"]] += 1
                count += 1
        assert count == part["keys"]
    assert len(keys) == ready["keys"] == 74466 and counts == ready["states"]
    assert digest.hexdigest() == ready["canonical_key_sha256"]
    only, = shapes
    return dict(columns=list(only), keys=len(keys), states=counts, partition_count=len(ready["partitions"]),
                canonical_key_sha256=digest.hexdigest())


def collect_candidate():
    result = S.read(launch.RESULT)
    assert result["scope_id"] == TASK and result["status"] == "PASS" and not result["formal_writes"]
    admission = W.checked(result["admission"])
    slot_ref = admission["slot"]
    slot = W.checked(slot_ref)
    coord = Path(slot_ref["path"]).parent
    assert coord.is_relative_to(S.PARALLEL/"monthly/wave20/controller_runs")
    outer_path = coord/"daily.exit.json"
    outer = S.read(outer_path)
    start = W.checked(outer["launch"])
    stdout = W.checked(outer["stdout"])
    assert stdout == S.pin(launch.RESULT), "DAILY_WRAPPER_STDOUT_DOES_NOT_PIN_ITS_RESULT"
    S.match(outer["stderr"])
    assert outer["source"] == "OWN_SUBPROCESS_WAIT" and outer["native_exit"] == 0 and not outer["interruption"]
    assert outer["pid"] == start["pid"] == admission["pid"]
    assert start["parent"] == slot["controller_pid"] and start["process_identity"] == admission["identity"]
    assert start["inherited_fd"] == admission["fd"]
    acquired = S.read(coord/"LOCK_ACQUIRED.json")
    assert acquired["pid"] == start["parent"] and acquired["fd"] == start["inherited_fd"]
    assert acquired["lock"] == slot["shared_lock"]["path"] == str(R.LOCK)
    assert (acquired["device"], acquired["inode"]) == (admission["device"], admission["inode"])
    assert not launch.D.previous_observer.exact_pid(start["pid"], admission["identity"])
    internal = W.checked(result["scheduler_exit"])
    internal_launch = W.checked(internal["launch"])
    assert internal["native_exit"] == 0 and internal["native_wait"] and internal["reason"] is None
    assert internal_launch["parent_pid"] == outer["pid"] and internal_launch["shared_lease_fd"] == admission["fd"]
    assert internal["pid"] == internal_launch["pid"]
    S.match(internal["log"])
    prepared_path = coord/"DAILY_PREPARED.json"
    prepared = S.read(prepared_path)
    assert prepared["task"] == TASK and prepared["parent_pid"] == outer["pid"]
    assert prepared["config"] == result["config"] and prepared["policy"] == result["policy"]
    assert set(prepared["native_preparation"]) == {
        "control_plan", "projection", "expected", "producer_preflight", "production_plan", "installed_final_plan",
    }
    for records in prepared["native_preparation"].values():
        S.verify_pins(records.values())
        assert W.checked(records["exit"])["native_exit"] == 0
    ready, b = map(W.checked, (result["ready"], result["receipt"]))
    assert ready["scope"]["bucket"] == 53 and ready["scope"]["year"] == "2023" and ready["origin"] == "REAL"
    assert ready["version"] == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1"
    assert b["task_id"] == TASK and b["task_identity"] == prepared["identity"] and b["status"] == "passed" and b["complete"]
    assert not b["efficacy_authorized"] and not b["effects"]
    assert b["observed"]["counts"] == dict(structure=result["structure"], numeric=result["independent_comparison"])
    assert result["structure"] == dict(checked=74466, expected=74466, differences=0, mode="full")
    assert result["independent_comparison"] == dict(checked=72, expected=72, differences=0, mode="prespecified_sample")
    S.verify_pins(b["observed"]["pins"])
    native = {}
    for phase in ("compute", "check"):
        item = result["native"][phase]
        terminal = W.checked(item["exit"])
        assert terminal["phase"] == phase and terminal["native_exit"] == terminal["supervisor_exit"] == 0
        assert not terminal["reconciled_orphan"] and terminal["reason"] is None
        S.verify_pins([item["worker_log"], *terminal["proofs"].values()])
        native[phase] = item["exit"]
    assert ready["pid"] == W.checked(native["compute"])["adapter_pid"]
    assert len(ready["partitions"]) == 57 and result["partitions"] == [p["pin"] for p in ready["partitions"]]
    assert {Path(p["path"]) for p in result["partitions"]} == set(launch.OUT.glob("native=*.jsonl.gz"))
    structure = verify_output(ready)
    assert structure["states"] == b["observed"]["states"]
    candidate = dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE,
        task_id=TASK, keys=74466, samples=72, calculate_only=True, effects=False,
        all_keys_independent_arithmetic=False, efficacy_authorized=False,
        identity=prepared["identity"], canonical_key_sha256=structure["canonical_key_sha256"],
        states=structure["states"], controller=S.pin(coord/"LOCK_ACQUIRED.json"),
        controller_daily_launch=S.pin(coord/"daily.launch.json"), controller_daily_slot=slot_ref,
        original_scheduler=S.pin(outer_path), internal_scheduler_exit=result["scheduler_exit"],
        original_native=native, B_receipt=result["receipt"], manifest=result["ready"],
        partitions=result["partitions"], final_plan=S.pin(prepared_path), original_result=S.pin(launch.RESULT),
        start_candidate=S.pin(launch.MATERIAL), frozen=S.pin(S.FROZEN/"ALL_SCOPE_READY.json"))
    return candidate, structure, coord


def pair_status(coord):
    lock = S.read(coord/"LOCK_ACQUIRED.json")
    daily = S.read(coord/"daily.exit.json")
    sibling = S.read(coord/"month.launch.json")
    holders = list(map(int, R.process_snapshot()["openers"]))
    result_path = coord/"RESULT.json"
    month_path = coord/"month.exit.json"
    timing = None
    if result_path.is_file():
        pair = S.read(result_path)
        month = S.read(month_path)
        assert pair["waits"]["daily"] == daily and pair["waits"]["month"] == month
        assert pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"]
        assert lock["pid"] not in holders and sibling["pid"] not in holders
        when = datetime.fromisoformat
        assert when(daily["at"]) <= when(month["at"]) <= when(pair["drain"]["at"])
        timing = dict(daily_end=daily["at"], month_end=month["at"], other_openers_drained=pair["drain"]["at"],
                      seconds_month_outlasted_daily=(when(month["at"])-when(daily["at"])).total_seconds(),
                      month_native_exit=month["native_exit"], parent_status=pair["status"])
    return dict(at=R.now(), daily_terminal=True, daily_native_exit=daily["native_exit"],
                daily_wait=S.pin(coord/"daily.exit.json"), daily_pid=daily["pid"],
                parent_pid=lock["pid"], parent_open_descriptor_observed=lock["pid"] in holders,
                month_pid=sibling["pid"], month_open_descriptor_observed=sibling["pid"] in holders,
                month_wait=S.pin(month_path) if month_path.is_file() else None,
                parent_terminal_report=S.pin(result_path) if result_path.is_file() else None,
                lock_openers=holders, native_terminal_order=timing, acquisition_attempted=False)


def formal_position():
    snapshot = H.raw_formal()
    base = H.assess(snapshot, S.pin(W.CANDIDATE))
    book = {e["task_id"]:e for e in map(json.loads, snapshot["raw"][H.L.EVENTS].splitlines()) if e.get("event") == S.EVENT}
    assert book[Q.PRIOR]["keys"] == 71598
    queue = S.read(H.QUEUE/"QUEUE.json")["tasks"]
    index = queue.index(TASK)
    assert queue[index-1:index+2] == [Q.PRIOR, TASK, NEXT]
    first = next(task for task in queue[index+1:] if task not in book)
    assert first == NEXT and base["current_earliest"] in (TASK, NEXT)
    return snapshot, dict(current_earliest=base["current_earliest"], next_after_53=first,
                          formal_53=book.get(TASK), axis=base["axis"],
                          missing=[base["missing_bucket_years"],base["missing_keys"]],
                          frozen_queue=S.pin(H.QUEUE/"QUEUE.json"))


def private_replay(snapshot, state, ref):
    if state["formal_53"]:
        return dict(state="FORMAL_EVENT_ALREADY_PRESENT", candidate_replay_run=False)
    original = H.LEDGER
    legacy = H.L
    binder = S.load("daily53_original_candidate_binder", HERE.parent/"wave2/adopt49.py")
    scoped = FunctionType(binder.changes_for.__code__, binder.changes_for.__globals__ | {
        "TASK":TASK, "KEYS":74466, "SAMPLES":72, "ROUTE":ROUTE, "CANDIDATE":CANDIDATE})
    commit = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes":scoped(legacy,ref)})
    root = Path(mkdtemp(prefix="daily53-ledger-copy-", dir=HERE))
    control, journal = root/"control", root/"journal"
    control.mkdir()
    for name, blob in snapshot["raw"].items():
        legacy.durable(control/name,blob)
    with legacy.writer(journal):
        assert commit(control,journal,original.S.snapshot(control),[ref],before_replace=lambda _:None) == [TASK]
        after = original.S.snapshot(control)
        assert commit(control,journal,after,[ref],before_replace=lambda _:None) == []
        assert original.S.snapshot(control) == after
    assert after["raw"][legacy.INDEX] == snapshot["raw"][legacy.INDEX]
    progress = json.loads(after["raw"][legacy.PROGRESS])
    previous = json.loads(snapshot["raw"][legacy.PROGRESS])
    projected, before = progress.pop(S.AXIS), previous.pop(S.AXIS)
    assert progress == previous and projected["accepted_keys"] == before["accepted_keys"] + 74466
    assert projected["accepted_bucket_years"] == before["accepted_bucket_years"] + 1
    return dict(state="PASS_ORIGINAL_TRANSACTION_ON_PRIVATE_COPY", projected=projected, duplicate_added=0,
                copy={key:S.pin(control/key) for key in legacy.NAMES}, formal_write=False)


def next_preflight():
    entry = H.frozen_matrix()[NEXT]
    ready = S.read(FROZEN/"READY.json")
    plan, samples = (W.checked(ready[key]) for key in ("first_bucket_plan","sample_plan"))
    scope = W.checked(entry["scope"])
    assert (entry["keys"], entry["samples"], entry["bucket"], entry["year"]) == (66312,72,54,"2023")
    assert plan["output_keys"] == ready["full_keys"] == scope["keys"] == 66312
    assert (plan["exact_candidate_frame_count"], len(plan["parts"])) == (1476,12)
    assert not entry["special_open_input_required"] and samples["samples"] == scope["samples"]
    sample_keys = [tuple(s["key"]) for s in samples["samples"]]
    assert len(set(sample_keys)) == 72 and Counter(k[2] for k in sample_keys) == {src:12 for src in S.SOURCES}
    projection = S.read(FROZEN/"PROJECTION_SCOPE.json")
    assert projection["plan"] == ready["first_bucket_plan"] and projection["samples"] == ready["sample_plan"]
    oracle = S.load("daily54_original_oracle_metadata",S.FROZEN/"oracle_job.py")
    materializer, _ = oracle.bind(FROZEN)
    _,_,old,frames = materializer.preflight()
    assert old == samples and sum(len(r["windows"]) for r in frames["observations"].values()) == 1476
    audited = S.validate_input(entry | {"plan":ready["first_bucket_plan"]},hash_cache=True)
    refs = [S.pin(FROZEN/"READY.json"),S.pin(FROZEN/"PROJECTION_SCOPE.json"),entry["scope"],
            ready["first_bucket_plan"],ready["sample_plan"],ready["targets"]]
    S.verify_pins(refs+list(projection["code"].values()))
    assert not BOARD.exists() and not S.owned_native(NEXT).exists()
    assert not any((FROZEN/name).is_file() for name in ("PROJECTION.json","EXPECTED_READY.json","EXPECTED_CANDIDATE.json"))
    files = subprocess.run(["rg","--files","--hidden","--no-ignore","-g","RESULT_READY.json","-g","SEGMENT_READY.json",
                            "-g","!**/.venv*/**",str(S.BOARD),str(S.PARALLEL)],
                           capture_output=True,text=True,check=True).stdout.splitlines()
    matches = []
    for name in files:
        doc = S.read(name)
        sc = doc.get("scope")
        if (NEXT in (doc.get("task"),doc.get("task_id"),doc.get("scope_id")) or
            (isinstance(sc,dict) and sc.get("bucket")==54 and sc.get("year")=="2023"
             and doc.get("version")=="OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1" and doc.get("origin")=="REAL")):
            matches.append(S.pin(name))
    assert not matches
    stage = FunctionType(H.preflight_control.__code__, H.preflight_control.__globals__ | {
        "HERE":HERE,"TASK":NEXT,"FROZEN":FROZEN,"BOARD_OWNER":BOARD,"write":write})
    sandbox = Path(mkdtemp(prefix="daily54-control-",dir=HERE))/"owner"
    native = stage(sandbox,dict(keys=66312,frozen_references=refs),isolated=True)
    assert not BOARD.exists()
    return dict(task=NEXT, keys=66312,samples=72,frame_count=1476,cache=plan["parts"],checked_input=audited,
                candidate_board=str(BOARD),prior_owners_found=matches,manifests_checked=len(files),native_plan=native,
                next_native_replay_argv=R.command(Path(native["config"]["path"]),Path(native["exact_policy"]["path"]),"plan"),
                production_started=False)


def main():
    snapshot, state = formal_position()
    candidate, structure, coord = collect_candidate()
    observed = pair_status(coord)
    if CANDIDATE.exists():
        assert S.read(CANDIDATE) == candidate
    else:
        write(CANDIDATE,candidate)
    ref = S.pin(CANDIDATE)
    replay = private_replay(snapshot,state,ref)
    preview = next_preflight()
    _, ended = formal_position()
    path = HERE/"ACCEPTANCE_AND_NEXT_PREFLIGHT.json"
    if path.exists():
        path = Path(preview["native_plan"]["owner"]).parent/path.name
    write(path,dict(at=R.now(),status="PASS_53_NATIVE_RECEIPT_AND_54_READONLY_PREFLIGHT",
                   candidate=ref, structure=structure, shared_at_start=observed,shared_at_end=pair_status(coord),
                   official_at_start=state,official_at_end=ended,private_original_transaction=replay,
                   next_preflight=preview,formal_writes=0,production_recomputed=False,shared_lock_acquired=False))
    print(json.dumps(S.pin(path),ensure_ascii=False))


if __name__ == "__main__":
    main()
