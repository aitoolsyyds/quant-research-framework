"""Continue one explicitly assigned Wave32 pair without repeating sealed phases."""

import argparse
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import NamedTemporaryFile
import time

HERE = Path(__file__).resolve().parent
CANDIDATE = HERE.parent
sys.path.insert(0, str(CANDIDATE))
from contract import DAY, ISSUER, MONTH, PAIR, PY, REAL_LOCK, ROOT, checked, need, pin, read
from fiscal_gate import AFTER, FORMAL, Pending, TECH_IDS, timestamp, zero
from review import original_functions


CONTROLLER = CANDIDATE / "controller.py"
STAGER = CANDIDATE / "preflight_candidate.py"
REVIEW = CANDIDATE / "review.py"
ADOPT = CANDIDATE / "admission/adopt.py"
SUPPLEMENT = AFTER / "SUPPLEMENT_RESULT.json"
TECH_RELEASE = AFTER / "SAME_INODE_RELEASE.json"
ACCEPTED = CANDIDATE / "accepted_native_pair"
FORMAL_PAIR = ACCEPTED / "FORMAL_POST.json"
GRANT = ADOPT.parent / "MODERATOR_WAVE32_ACTUAL_PAIR_GRANT.json"
RUNS = CANDIDATE / "controller_runs"
SCOPES = {DAY: (65790, 72), MONTH: (27084, 1464)}
COUNTS = {"MONTH61_formal_axis_current": [660, 19017543], "OTHER39_daily6_formal_axis_current": [902, 53831898]}
DECISION = "RUN_DAILY63_2023_AND_MONTH36_2017_AFTER_FISCAL118_AND_TECH196163_196419"
POST = "POST_WAVE32_ACTUAL_DAILY63_2023_AND_MONTH36_2017_TOGETHER"
PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"
NATIVE_WAIT_SECONDS = 180
PAIR_MINUTES = 25


def now():
    return datetime.now(timezone.utc)


def exact(ref, target):
    need(target.is_file() and target.resolve() == target and checked(ref) == target,
         f"EXACT_ORIGINAL_RECORD:{target.name}")
    return read(target)


def publish_bytes(path, data):
    if not path.exists():
        with NamedTemporaryFile("wb", dir=path.parent) as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
            try:
                os.link(out.name, path)
            except FileExistsError:
                pass
        folder = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)
    need(path.resolve() == path and path.read_bytes() == data, f"PRESERVE_EXISTING_DIFFERENT:{path.name}")
    return pin(path)


def publish(path, value):
    return publish_bytes(path, (json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n").encode())


def command(entry, *args):
    return [str(PY), "-I", "-B", "-u", str(entry), *args]


def json_output(data):
    return json.loads(data.strip().splitlines()[-1])


def completed(command_line, timeout):
    proc = subprocess.run(command_line, cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=False)
    if proc.returncode != 0:
        detail = (proc.stdout + proc.stderr).strip()
        if proc.returncode == 75 and ("PENDING" in detail or "WAITING_FOR" in detail):
            raise Pending(detail)
        raise ValueError(f"ORIGINAL_COMMAND_FAILED:{proc.returncode} {detail}")
    return json_output(proc.stdout)


def process(pid):
    proc = subprocess.run(["/bin/ps", "-ww", "-p", str(pid), "-o", "stat=", "-o", "lstart=", "-o", "command="],
                          capture_output=True, text=True, timeout=5, check=False)
    if proc.returncode == 1 and not proc.stdout.strip():
        return None
    need(proc.returncode == 0, "PROCESS_IDENTITY_UNAVAILABLE")
    state, *rest = proc.stdout.split(maxsplit=6)
    need(len(rest) == 6, "PROCESS_IDENTITY_SHAPE")
    return None if state.startswith("Z") else {"pid": pid, "born": " ".join(rest[:5]), "argv": rest[-1].strip()}


def wait_technical(pid, wait_seconds, poll):
    deadline = time.monotonic() + wait_seconds
    observed = None
    while True:
        if SUPPLEMENT.is_file():
            ref = pin(SUPPLEMENT)
            result = exact(ref, SUPPLEMENT)
            need(result["status"] == "PASS_BOTH_SUPPLEMENTS" and result["formal_credit_delta"] == 0
                 and [entry["native"] for entry in result["checks"]] == list(TECH_IDS)
                 and all(zero(entry["exit"]) for entry in result["checks"]),
                 "TECHNICAL_SUPPLEMENTS_FAILED_OR_OLD_SCOPE")
            if TECH_RELEASE.is_file() and FORMAL.is_file():
                exact(result["same_inode_release"], TECH_RELEASE)
                return ref
        else:
            live = process(pid)
            if not SUPPLEMENT.is_file():
                need(live is not None and "follow_supplement.py wait --dispatch-pid " in live["argv"]
                     and (observed is None or observed == live), "TECHNICAL_FOLLOWER_LOST_WITHOUT_FINAL_PUBLICATION")
                observed = live
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise Pending("WAITING_FOR_TECHNICAL_RELEASE_OR_FISCAL118")
        time.sleep(min(poll, remaining))


def stage(state, technical, *, existing_job):
    location = state / "STAGED.json"
    if location.is_file():
        saved = read(location)
        need(saved["technical_supplement"] == technical
             and saved["fiscal_formal"] == pin(FORMAL)
             and saved["controller"] == pin(CONTROLLER) and saved["stager"] == pin(STAGER),
             "SEALED_WAVE32_STAGE_PREDECESSOR_OR_SOURCE_DRIFT")
        if not existing_job:
            observed = completed(command(CONTROLLER, "preflight"), 250)
            need({k: observed[k] for k in ("status", "pair", "contract_sha256", "fiscal", "custody")} ==
                 {k: saved["result"][k] for k in ("status", "pair", "contract_sha256", "fiscal", "custody")},
                 "SEALED_WAVE32_PREFLIGHT_CONTRACT_DRIFT")
        return saved
    need(not existing_job, "NATIVE_OWNER_EXISTS_WITHOUT_ORIGINAL_STAGE_PRESERVE")
    result = completed(command(STAGER, "stage"), 250)
    formal = pin(FORMAL)
    need(result["status"] == "READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE" and result["pair"] == PAIR
         and result["fiscal"] == formal and not any(result[k] for k in
                 ("production_started", "production_lock_opened", "formal_write")), "WAVE32_PRIVATE_STAGE_REQUIRED")
    links = exact(result["custody"], CANDIDATE / "PREDECESSORS.json")
    need(links["technical"]["supplements"] == technical and links["fiscal"]["official"] == formal,
         "WAVE32_STAGE_SELECTED_PREDECESSOR_DRIFT")
    saved = dict(result=result, fiscal_formal=formal, technical_supplement=technical,
                 technical_release=links["technical"]["same_inode_release"], technical=links["technical"],
                 issuer=ISSUER, controller=pin(CONTROLLER), stager=pin(STAGER))
    publish(location, saved)
    return saved


def args_for(job, saved):
    fiscal = saved["fiscal_formal"]
    return ["--job", job.name, "--formal", fiscal["path"], "--formal-sha256", fiscal["sha256"],
            "--contract-sha256", saved["result"]["contract_sha256"], "--wait-seconds", str(NATIVE_WAIT_SECONDS)]


def signed_slot(job, saved):
    path = job / "JOINT_SLOT.json"
    marker = job / "JOINT_SLOT.sha256"
    sent = read(path)
    ref = pin(path)
    begin, end = timestamp(sent["start_at"]), timestamp(sent["end_at"])
    need(marker.read_text().strip() == ref["sha256"] and sent["request"] == pin(job / "REQUEST.json")
         and sent["technical_handoff"] == saved["technical"] and sent["fiscal_formal"] == saved["fiscal_formal"]
         and sent["contract_sha256"] == saved["result"]["contract_sha256"] and sent["pair"] == PAIR
         and sent["issuer_chat"] == ISSUER and sent["decision"] == DECISION
         and timestamp(saved["technical"]["technical_closed_at"]) <= begin and end - begin == timedelta(minutes=PAIR_MINUTES),
         "EXISTING_WAVE32_SLOT_DRIFT")
    return ref, sent


def start_dispatch(job, state, saved):
    args = command(CONTROLLER, "dispatch", *args_for(job, saved))
    intent = state / "DISPATCH_INTENT.json"
    launch_file = state / "DISPATCH_LAUNCH.json"
    need(not intent.exists() and not launch_file.exists() and not job.exists(), "EXISTING_DISPATCH_INTENT_PRESERVE")
    source = publish(intent, {"argv": args, "job": str(job), "stage": pin(state / "STAGED.json"), "at": now().isoformat()})
    with (state / "dispatch.log").open("xb") as log:
        parent = subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    identity = process(parent.pid)
    if identity is None:
        code = parent.wait()
        publish(launch_file, {"intent": source, "pid": parent.pid, "identity": None, "early_exit": code})
        need((job / "WAIT.json").is_file(), f"DISPATCH_ENDED_BEFORE_ORIGINAL_WAIT:{code}")
    else:
        publish(launch_file, {"intent": source, "pid": parent.pid, "identity": identity})
    return parent


def assert_dispatch_live(job, state, saved):
    intent = read(state / "DISPATCH_INTENT.json")
    need(intent["stage"] == pin(state / "STAGED.json") and intent["job"] == str(job)
         and intent["argv"] == command(CONTROLLER, "dispatch", *args_for(job, saved)), "DISPATCH_INTENT_DRIFT")
    path = state / "DISPATCH_LAUNCH.json"
    if not path.is_file():
        need((job / "WAIT.json").is_file(), "DISPATCH_INTENT_WITHOUT_ORIGINAL_LAUNCH_PRESERVE")
        return
    record = read(path)
    need(record["intent"] == pin(state / "DISPATCH_INTENT.json"), "DISPATCH_PARENT_INTENT_DRIFT")
    if not (job / "WAIT.json").is_file():
        current = process(record["pid"])
        # On macOS a venv interpreter can exec the framework binary with the same PID and arguments.
        recorded = record["identity"]
        same = (current and recorded and current["pid"] == recorded["pid"] and current["born"] == recorded["born"]
                and current["argv"].endswith(" " + " ".join(intent["argv"][1:])))
        need((job / "WAIT.json").is_file() or same,
             "DISPATCH_PROCESS_GONE_WITHOUT_ORIGINAL_WAIT_PRESERVE")


def slot(job, state, saved):
    ready = job / "REQUEST.json"
    marker = job / "JOINT_SLOT.sha256"
    path = job / "JOINT_SLOT.json"
    until = time.monotonic() + NATIVE_WAIT_SECONDS
    while not ready.is_file():
        if (job / "WAIT.json").is_file():
            return
        assert_dispatch_live(job, state, saved)
        if time.monotonic() >= until:
            raise Pending("ORIGINAL_WAVE32_REQUEST_UNOBSERVED")
        time.sleep(.4)
    request = read(ready)
    expiry = timestamp(request["at"]) + timedelta(seconds=NATIVE_WAIT_SECONDS)
    if (job / "WAIT.json").is_file() or now() >= expiry:
        return
    if marker.is_file():
        signed_slot(job, saved)
        return
    remaining = (expiry - now()).total_seconds()
    if remaining <= 2:
        return
    binding = completed(command(CONTROLLER, "slot-binding", *args_for(job, saved)), min(120, remaining - 1))
    need(binding["issuer_chat"] == ISSUER and binding["decision"] == DECISION and binding["pair"] == PAIR
         and binding["request"] == pin(ready) and binding["fiscal_formal"] == saved["fiscal_formal"]
         and binding["contract_sha256"] == saved["result"]["contract_sha256"]
         and binding["technical_handoff"] == saved["technical"], "EXACT_WAVE32_REQUEST_BINDING")
    instant = now()
    if instant >= expiry or (job / "WAIT.json").is_file():
        return
    if path.is_file():
        prior = read(path)
        begin, end = timestamp(prior["start_at"]), timestamp(prior["end_at"])
        need(prior == binding | {"start_at": prior["start_at"], "end_at": prior["end_at"]}
             and timestamp(saved["technical"]["technical_closed_at"]) <= begin <= instant < end
             and end - begin == timedelta(minutes=PAIR_MINUTES), "EXISTING_UNSIGNED_SLOT_DRIFT_OR_EXPIRED")
        ref = pin(path)
    else:
        need(timestamp(saved["technical"]["technical_closed_at"]) <= instant, "SLOT_BEFORE_TECHNICAL_RELEASE")
        ref = publish(path, binding | {"start_at": instant.isoformat(),
                                      "end_at": (instant + timedelta(minutes=PAIR_MINUTES)).isoformat()})
    publish_bytes(marker, (ref["sha256"] + "\n").encode())


def native_terminal(job, state, saved, parent=None):
    wait = job / "WAIT.json"
    until = time.monotonic() + 1800
    while not wait.is_file():
        if parent is not None and parent.poll() is not None and not wait.is_file():
            raise ValueError(f"DISPATCH_EXITED_WITHOUT_ORIGINAL_WAIT:{parent.returncode}")
        assert_dispatch_live(job, state, saved)
        if time.monotonic() >= until:
            raise Pending("ORIGINAL_WAVE32_PARENT_WAIT_UNOBSERVED_PRESERVE")
        time.sleep(1)
    row = read(wait)
    need(row["source"] == "ACTUAL_PARENT_WAIT" and zero(row["native_exit"]),
         "ACTUAL_WAVE32_PARENT_FAILED_PRESERVE")
    if parent is not None:
        need(zero(parent.wait(timeout=15)), "ACTUAL_DISPATCHER_EXIT_DISAGREES_WITH_ORIGINAL_WAIT")
    result, wait_ref, result_ref, custody = original_functions()["native_waits"](job, {"daily": DAY, "month": MONTH})
    need(wait_ref == pin(wait) and result["production"], "EXACT_WAVE32_REAL_ORIGINAL_WAITS")
    slot_ref, signed = signed_slot(job, saved)
    launch = exact(row["launch"], job / "LAUNCH.json")
    claim = read(CANDIDATE / "PAIR_ISSUED.json")
    need(launch["argv"] == command(CONTROLLER, "parent", *args_for(job, saved))
         and signed["controller_pid"] == launch["pid"] == row["pid"]
         and claim["slot"] == slot_ref and claim["pair"] == PAIR and claim["request"] == signed["request"]
         and claim["actual_acquisition"] == result["acquisition"], "WAVE32_ACTUAL_PARENT_OR_SIGNED_CLAIM_DRIFT")
    return wait_ref, result_ref, custody


def release_once(job, wait_ref, result_ref, custody, *, lock=REAL_LOCK, budget=300):
    shared = {"path": str(lock), "device": custody["device"], "inode": custody["inode"]}
    need(custody["lock"] == str(lock), "WAVE32_RELEASE_WRONG_LOCK_PATH")
    required = {**shared, "parent_actual_wait": wait_ref, "pair_result": result_ref,
                "source": "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE", "acquired": True, "closed": True}
    wait = exact(wait_ref, job / "WAIT.json")
    exact(result_ref, job / "RESULT.json")
    path = job / "SAME_INODE_RELEASE.json"
    if path.is_file():
        saved = read(path)
        need(all(saved[k] == v for k, v in required.items())
             and timestamp(wait["at"]) <= timestamp(saved["acquired_at"]) <= timestamp(saved["closed_at"]),
             "WAVE32_EXISTING_RELEASE_DRIFT")
        return pin(path)
    until = time.monotonic() + budget
    while True:
        try:
            fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                info = os.fstat(fd)
                need((info.st_dev, info.st_ino) == (shared["device"], shared["inode"]), "PRODUCTION_INODE_REPLACED")
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = now()
            finally:
                os.close(fd)
            break
        except BlockingIOError:
            if time.monotonic() >= until:
                raise Pending("WAITING_FOR_WAVE32_EXCLUSIVE_SAME_INODE_RELEASE")
            time.sleep(min(3, max(0, until - time.monotonic())))
    closed = now()
    need(timestamp(wait["at"]) <= acquired <= closed, "WAVE32_ORIGINAL_WAIT_BEFORE_RELEASE")
    return publish(path, required | {"acquired_at": acquired.isoformat(), "closed_at": closed.isoformat()})


def review_once(job, state, wait, result, release):
    path = state / "REVIEW_READY.json"
    observed = read(path) if path.is_file() else completed(command(REVIEW, "--job", job.name), 300)
    need(observed["status"] == "ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED" and observed["formal_write"] is False
         and (observed["parent_wait"], observed["pair"], observed["release"]) == (wait, result, release),
         "WAVE32_PHYSICAL_REVIEW_WRONG_NATIVE_TERMINAL")
    parent = ACCEPTED / job.name
    daily = exact(observed["candidates"]["daily"], parent / "DAILY_CANDIDATE.json")
    month = exact(observed["candidates"]["monthly"], parent / "MONTH_CANDIDATE.json")
    need(daily["task_id"] == DAY and (daily["keys"], daily["samples"]) == SCOPES[DAY]
         and month["scope"] == MONTH and (month["formal_keys"], month["independent_samples"]) == SCOPES[MONTH],
         "WAVE32_ORIGINAL_PHYSICAL_SCOPE_DRIFT")
    exact(daily["product"], parent / "DAILY_PHYSICAL.json")
    exact(month["inventory"], parent / "MONTH_PHYSICAL.json")
    if not path.is_file():
        publish(path, observed)
    return observed


def verify_plan(plan, job, review):
    e = plan["evidence"]
    need(plan["decision"] == POST and plan["issuer_chat"] == ISSUER and plan["pair"] == PAIR
         and plan["formal_output"] == str(FORMAL_PAIR) and plan["admission_source"] == pin(ADOPT)
         and e["job"] == job.name and e["pair"] == review["pair"] and e["parent_wait"] == review["parent_wait"]
         and e["same_inode_release"] == review["release"] and e["daily"] == review["candidates"]["daily"]
         and e["month"] == review["candidates"]["monthly"] and e["projected_counts"] == COUNTS
         and len(plan["books"]) == 3 and plan["books"] == e["formal_three_books_before"], "WAVE32_EXACT_FORMAL_PLAN")


def read_formal(job, review, plan, *, exact_totals):
    value = read(FORMAL_PAIR)
    need(value["status"] == PASS and value["repeat_added"] == 0 and value["counts"] == COUNTS
         and value["pair"] == review["pair"] and value["parent_actual_wait"] == review["parent_wait"]
         and value["same_inode_release"] == review["release"] and value["daily_candidate"] == review["candidates"]["daily"]
         and value["month_candidate"] == review["candidates"]["monthly"] and value["formal_write"] is True,
         "WAVE32_FORMAL_READBACK_SCOPE_OR_TERMINAL_DRIFT")
    refs = plan["books"]
    before = next(ref for name, ref in refs.items() if name.endswith(".jsonl"))
    raw = Path(before["path"]).read_bytes()
    need(sha256(raw[:before["bytes"]]).hexdigest() == before["sha256"], "FORMAL_EVENT_PREFIX_DRIFT")
    rows = [json.loads(line) for line in raw[before["bytes"]:].splitlines()]
    own = [row for row in rows if set(row.get("slots") or ()).intersection(PAIR)]
    month = read(checked(review["candidates"]["monthly"]))
    need(len(own) == 2 and rows[:2] == own == value["events"]
         and [row["slots"] for row in own] == [[MONTH], [DAY]]
         and [row["evidence"] for row in own] == [month, review["candidates"]["daily"]]
         and all(row["effects"] is False for row in own), "WAVE32_FORMAL_EXACT_TWO_EVENT_APPEND")
    if exact_totals:
        index = next(ref for name, ref in refs.items() if "索引" in name)
        progress = read(Path(next(ref for name, ref in refs.items() if "百分比" in name)["path"]))
        need(pin(Path(index["path"])) == index and len(rows) == 2 and
             all([progress[k]["accepted_bucket_years"], progress[k]["accepted_keys"]] == totals
                 for k, totals in COUNTS.items()), "WAVE32_FORMAL_ACTUAL_THREE_BOOK_READBACK")
    return {"status": PASS, "formal_post": pin(FORMAL_PAIR), "repeat_added": 0, "job": job.name}


def post_once(job, state, reviewed):
    plan_path, started, waited = [state / name for name in ("FORMAL_PLAN.json", "POST_LAUNCH.json", "POST_WAIT.json")]
    plan = read(plan_path) if plan_path.is_file() else completed(command(ADOPT, "plan", "--job", job.name), 300)
    verify_plan(plan, job, reviewed)
    if not plan_path.is_file():
        publish(plan_path, plan)
    if waited.is_file():
        terminal = read(waited)
        need(terminal["source"] == "ACTUAL_PARENT_WAIT" and terminal["launch"] == pin(started)
             and terminal["stdout"] == pin(state / "post.stdout") and terminal["stderr"] == pin(state / "post.stderr")
             and zero(terminal["native_exit"]), "WAVE32_PREVIOUS_FORMAL_POST_FAILED_PRESERVE")
    if FORMAL_PAIR.is_file():
        need(GRANT.is_file() and read(GRANT) == plan, "FORMAL_RECEIPT_REQUIRES_ORIGINAL_COORDINATOR_GRANT")
        return read_formal(job, reviewed, plan, exact_totals=False)
    need(not started.exists() and not waited.exists() and not (state / "POST_INTENT.json").exists(),
         "WAVE32_EXISTING_POST_ATTEMPT_PRESERVE")
    grant = publish(GRANT, plan)
    argv = command(ADOPT, "post-for-coordinator", "--job", job.name, "--grant", grant["path"],
                   "--grant-sha256", grant["sha256"])
    intent = publish(state / "POST_INTENT.json", dict(argv=argv, grant=grant, at=now().isoformat()))
    output, errors = state / "post.stdout", state / "post.stderr"
    with output.open("xb") as out, errors.open("xb") as err:
        proc = subprocess.Popen(argv, cwd=ROOT, stdout=out, stderr=err, start_new_session=True)
        launch = publish(started, dict(intent=intent, pid=proc.pid, at=now().isoformat()))
        try:
            status = proc.wait(timeout=300)
        except subprocess.TimeoutExpired as error:
            raise Pending("WAVE32_POST_STILL_UNSETTLED_PRESERVE_INTENT") from error
    publish(waited, dict(source="ACTUAL_PARENT_WAIT", pid=proc.pid, native_exit=status,
                         launch=launch, stdout=pin(output), stderr=pin(errors), at=now().isoformat()))
    need(zero(status), f"WAVE32_ORIGINAL_FORMAL_POST_FAILED:{status}: {errors.read_text()}")
    response = json_output(output.read_text())
    report = read_formal(job, reviewed, plan, exact_totals=True)
    need(response["formal_post"] == report["formal_post"] and response["status"] == PASS and response["repeat_added"] == 0,
         "WAVE32_ACTUAL_FORMAL_CHILD_READBACK_DRIFT")
    return report


def follow(job, state, tech_pid, wait_seconds, poll):
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    state.mkdir(exist_ok=True)
    with (state / "follower.lock").open("ab") as private:
        try:
            fcntl.flock(private.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise Pending("WAVE32_PRIVATE_FOLLOWER_ALREADY_RUNNING") from error
        if FORMAL_PAIR.is_file():
            need((state / "REVIEW_READY.json").is_file() and (state / "FORMAL_PLAN.json").is_file(),
                 "EXISTING_FORMAL_WITHOUT_OWNED_READBACK_PRESERVE")
            reviewed = read(state / "REVIEW_READY.json")
            report = post_once(job, state, reviewed)
            final = state / "FINAL_READBACK.json"
            if final.is_file():
                need(read(final) == report, "SEALED_FINAL_READBACK_DRIFT")
            return report
        print(f"WAITING_FOR_TECHNICAL_SUPPLEMENTS_PLUS_FISCAL118 pid={os.getpid()} predecessor={tech_pid}", flush=True)
        technical = wait_technical(tech_pid, wait_seconds, poll)
        already = job.exists() or (state / "DISPATCH_INTENT.json").is_file()
        saved = stage(state, technical, existing_job=already)
        parent = None if already else start_dispatch(job, state, saved)
        if not (job / "WAIT.json").is_file():
            slot(job, state, saved)
        wait, result, custody = native_terminal(job, state, saved, parent)
        links = exact(saved["result"]["custody"], CANDIDATE / "PREDECESSORS.json")
        need({k: custody[{"path": "lock"}.get(k, k)] for k in ("path", "device", "inode")} ==
             links["fiscal"]["same_inode"], "WAVE32_PAIR_AND_PREDECESSOR_INODE_DRIFT")
        release = release_once(job, wait, result, custody, lock=REAL_LOCK)
        reviewed = review_once(job, state, wait, result, release)
        report = post_once(job, state, reviewed)
        publish(state / "FINAL_READBACK.json", report)
        return report


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("status", "follow"))
    cli.add_argument("--job", default="moderator-after-technical196163-196419")
    cli.add_argument("--technical-pid", type=int, default=1259)
    cli.add_argument("--wait-seconds", type=int, default=10800)
    cli.add_argument("--poll-seconds", type=int, default=5)
    args = cli.parse_args()
    try:
        need(re.fullmatch(r"[A-Za-z0-9_-]{1,55}", args.job) and args.technical_pid > 1
             and 0 <= args.wait_seconds <= 14400 and 1 <= args.poll_seconds <= 30, "BOUNDED_ORIGINAL_FOLLOW_ARGS")
        job, state = RUNS / args.job, HERE / args.job
        need(job.resolve() == job and state.resolve() == state, "ORIGINAL_NATIVE_JOB_PATH_ALIAS")
        if args.mode == "status":
            ref = wait_technical(args.technical_pid, 0, args.poll_seconds)
            result = dict(status="ORIGINAL_TECHNICAL_AGGREGATE_READY", technical=ref, formal_pair=FORMAL_PAIR.is_file())
        else:
            result = follow(job, state, args.technical_pid, args.wait_seconds, args.poll_seconds)
    except (Pending, subprocess.TimeoutExpired) as error:
        print(json.dumps(dict(status="PENDING_OR_EXISTING_ATTEMPT_PRESERVED", reason=str(error)), ensure_ascii=False))
        return 75
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        print(json.dumps(dict(status="REFUSED_PRESERVE_EXISTING_ATTEMPT", reason=str(error)), ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
