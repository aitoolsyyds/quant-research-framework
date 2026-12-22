"""Private-only protocol fixture executed as real, short-lived children."""

from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time


ENTRY = Path(__file__).resolve()
ROOT = next(path for path in ENTRY.parents if (path / ".wave32-private").is_file())
C = ROOT / "candidate"
CTRL = C / "controller.py"
ACCEPTED = C / "accepted_native_pair"
SETTINGS = json.loads((ROOT / "fixture.json").read_bytes())
DAY, MONTH = SETTINGS["pair"]
PAIR = [DAY, MONTH]


def at():
    return datetime.now(timezone.utc).isoformat()


def pin(path):
    path = Path(path)
    data = path.read_bytes()
    return dict(path=str(path), sha256=sha256(data).hexdigest(), bytes=len(data))


def read(path):
    return json.loads(Path(path).read_bytes())


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as out:
        json.dump(data, out)
    return pin(path)


def flag(name):
    return sys.argv[sys.argv.index(name) + 1]


def cmd(mode):
    return [sys.executable, "-I", "-B", "-u", str(CTRL), mode, *sys.argv[2:]]


def stage():
    custody = C / "PREDECESSORS.json"
    if not custody.exists():
        save(custody, {"fiscal": {"official": SETTINGS["fiscal"], "same_inode": SETTINGS["lock"]},
                       "technical": SETTINGS["technical"]})
    return {"status": "READY_FOR_CONTROLLER_ISSUANCE_NO_COMPUTE", "pair": PAIR,
            "contract_sha256": "0" * 64, "fiscal": SETTINGS["fiscal"], "custody": pin(custody),
            "production_started": False, "production_lock_opened": False, "formal_write": False}


def dispatch(job):
    job.mkdir(parents=True)
    with (job / "parent.stdout").open("xb") as out, (job / "parent.stderr").open("xb") as err:
        proc = subprocess.Popen(cmd("parent"), stdout=out, stderr=err)
        launch = save(job / "LAUNCH.json", {"pid": proc.pid, "argv": cmd("parent"), "at": at()})
        status = proc.wait()
    result = job / "RESULT.json"
    save(job / "WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "pid": proc.pid, "native_exit": status,
                            "at": at(), "launch": launch, "controller_result": pin(result) if result.exists() else None})
    return status


def binding(job):
    request = read(job / "REQUEST.json")
    return dict(issuer_chat=SETTINGS["issuer"], decision=SETTINGS["decision"], pair=PAIR,
                request=pin(job / "REQUEST.json"), fiscal_formal=SETTINGS["fiscal"],
                contract_sha256=request["contract_sha256"], technical_handoff=SETTINGS["technical"],
                controller_pid=request["pid"], controller_identity=[request["pid"], "fixture"])


def parent(job):
    save(job / "REQUEST.json", {"pid": os.getpid(), "at": at(), "contract_sha256": "0" * 64, "pair": PAIR})
    until = time.monotonic() + 10
    while not (job / "JOINT_SLOT.sha256").exists():
        assert time.monotonic() < until
        time.sleep(.03)
    assert (job / "JOINT_SLOT.sha256").read_text().strip() == pin(job / "JOINT_SLOT.json")["sha256"]
    waits, business = {}, {}
    with open(SETTINGS["lock"]["path"], "rb") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        lease = save(job / "LOCK_ACQUIRED.json", {"pid": os.getpid(), "fd": lock.fileno(), "at": at(),
                      "lock": SETTINGS["lock"]["path"], "device": SETTINGS["lock"]["device"],
                      "inode": SETTINGS["lock"]["inode"]})
        save(C / "PAIR_ISSUED.json", {"slot": pin(job / "JOINT_SLOT.json"), "pair": PAIR,
             "request": pin(job / "REQUEST.json"), "actual_acquisition": lease})
        for role, scope in (("daily", DAY), ("month", MONTH)):
            expected = 9 if SETTINGS["fault"] == role else 0
            argv = [sys.executable, "-I", "-B", "-c",
                    "import os,sys; assert os.fstat(int(sys.argv[1])).st_ino == int(sys.argv[2]); "
                    "raise SystemExit(int(sys.argv[3]))", str(lock.fileno()), str(SETTINGS["lock"]["inode"]), str(expected)]
            process = subprocess.Popen(argv, pass_fds=(lock.fileno(),))
            launch = save(job / f"{role}.launch.json", {"parent": os.getpid(), "pid": process.pid,
                          "inherited_fd": lock.fileno(), "at": at()})
            status = process.wait()
            row = {"source": "OWN_SUBPROCESS_WAIT", "pid": process.pid, "native_exit": status, "at": at(),
                   "interruption": None, "launch": launch}
            save(job / f"{role}.exit.json", row)
            waits[role] = row
            if status != 0:
                break
            business[role] = {"receipt": save(job / f"{role}.receipt.json", {"task_id": scope})}
    success = set(business) == {"daily", "month"}
    save(job / "RESULT.json", {"status": "PASS_PAIR" if success else "ISSUES", "production": True,
         "problems": {} if success else {"stub": "child_nonzero"}, "formal_write": False, "shared_fd_closed": True,
         "explicit_unlock": False, "drain": {"all_other_openers_gone": True, "other_openers": [], "at": at()},
         "business": business, "waits": waits, "daily_plan": {"task": DAY}, "acquisition": lease})
    return 0 if success else 1


def review(job):
    out = ACCEPTED / job.name
    daily = save(out / "DAILY_CANDIDATE.json", {"task_id": DAY, "keys": 65790, "samples": 72,
                 "product": save(out / "DAILY_PHYSICAL.json", {"stub": DAY})})
    month = save(out / "MONTH_CANDIDATE.json", {"scope": MONTH, "formal_keys": 27084, "independent_samples": 1464,
                 "inventory": save(out / "MONTH_PHYSICAL.json", {"stub": MONTH})})
    return dict(status="ORIGINAL_PHYSICAL_PAIR_CANDIDATES_VERIFIED", parent_wait=pin(job / "WAIT.json"),
                pair=pin(job / "RESULT.json"), release=pin(job / "SAME_INODE_RELEASE.json"),
                candidates={"daily": daily, "monthly": month}, formal_write=False)


def plan(job):
    out = ACCEPTED / job.name
    e = dict(job=job.name, pair=pin(job / "RESULT.json"), parent_wait=pin(job / "WAIT.json"),
             same_inode_release=pin(job / "SAME_INODE_RELEASE.json"), daily=pin(out / "DAILY_CANDIDATE.json"),
             month=pin(out / "MONTH_CANDIDATE.json"), projected_counts=SETTINGS["counts"],
             formal_three_books_before=SETTINGS["books"])
    return dict(issuer_chat=SETTINGS["issuer"], decision=SETTINGS["post"], pair=PAIR,
                formal_output=str(ACCEPTED / "FORMAL_POST.json"), books=SETTINGS["books"], evidence=e,
                admission_source=pin(ENTRY))


def post(job):
    grant = Path(flag("--grant"))
    assert grant.parent == C / "admission" and pin(grant)["sha256"] == flag("--grant-sha256")
    template = plan(job)
    assert read(grant) == template
    if SETTINGS["fault"] == "post":
        raise SystemExit(8)
    e = template["evidence"]
    events = [{"slots": [MONTH], "effects": False, "evidence": read(e["month"]["path"])},
              {"slots": [DAY], "effects": False, "evidence": e["daily"]}]
    event_path = Path(SETTINGS["books"]["验收记录.jsonl"]["path"])
    with event_path.open("a") as out:
        for row in events:
            out.write(json.dumps(row) + "\n")
    progress_path = Path(SETTINGS["books"]["阶段进度百分比_当前.json"]["path"])
    progress_path.write_text(json.dumps({key: {"accepted_bucket_years": totals[0], "accepted_keys": totals[1]}
                                         for key, totals in SETTINGS["counts"].items()}))
    output = save(ACCEPTED / "FORMAL_POST.json", dict(status=SETTINGS["pass"], repeat_added=0, counts=SETTINGS["counts"],
                  events=events, pair=e["pair"], parent_actual_wait=e["parent_wait"], same_inode_release=e["same_inode_release"],
                  daily_candidate=e["daily"], month_candidate=e["month"], formal_write=True))
    print("fixture emitted a diagnostic before the final structured receipt")
    return dict(status=SETTINGS["pass"], formal_post=output, repeat_added=0)


mode = sys.argv[1]
if mode in ("stage", "preflight"):
    result = stage()
else:
    job = C / "controller_runs" / flag("--job")
    if mode == "dispatch":
        raise SystemExit(dispatch(job))
    if mode == "parent":
        raise SystemExit(parent(job))
    result = {"slot-binding": binding, "--job": review, "plan": plan, "post-for-coordinator": post}[mode](job)
print(json.dumps(result))
