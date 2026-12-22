"""Real private subprocess waits for pending, failed, completed and replayed follow paths."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import follow as F

WORKER = """
from pathlib import Path
from hashlib import sha256
from datetime import datetime, timezone
import json,os,subprocess,sys
home=Path(__file__).resolve().parent
mode=sys.argv[1]
def print_out(obj, rc=0):
    print(json.dumps(obj)); raise SystemExit(rc)
def at():
    return datetime.now(timezone.utc).isoformat()
def load(path):
    return json.loads(path.read_bytes())
def key(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
def store(path, value):
    with path.open('x') as f:json.dump(value,f)
    return key(path)
settings=load(home/'mode.json')
with (home/'calls.log').open('a') as f:f.write(mode+'\\n')
scope='cross26.00.2017'
segment='000_008'
ino={'path':str(home/'distinct-private-inode'),'device':7,'inode':99}
slot=home/'SLOT-attempt-001.json'
attempt=home/'attempt-001'
if mode=='preflight':
    if settings['mode']=='pending':
        print_out(dict(status='WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE',
                       production_started=False, production_lock_opened=False,formal_credit=0),75)
    if settings['mode']=='failure-before-issue':
        print_out(dict(status='CROSS26_2017_MANAGED_REFUSED_PRESERVE',reason='NONZERO_OR_NONACTUAL_PARENT_WAIT',
                       production_started=False, production_lock_opened=False,formal_credit=0),75)
    payload=dict(scope=scope,segment=segment,shared_lock=ino,daily_month=dict(formal_at=at()),
                fixture_only=True,formal_credit=0,precondition=key(home/'precondition.json'))
    print_out(dict(status='STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR',slot_fields=payload,
                   production_started=False,production_lock_opened=False,formal_credit=0))
if mode=='native-child':
    print_out({'private_fixture_only':True,'native_pid':os.getpid()},17 if settings['mode']=='real-a-failure' else 0)
assert sys.argv[2]==key(slot)['sha256']
if mode=='dispatch':
    attempt.mkdir()
    args=[sys.executable,'-I','-B',str(Path(__file__).resolve()),'native-child',key(slot)['sha256']]
    with (attempt/'native.stdout').open('xb') as out,(attempt/'native.stderr').open('xb') as err:
        p=subprocess.Popen(args,stdout=out,stderr=err)
        start=store(attempt/'LAUNCH.json',{'source':'ACTUAL_CHILD_LAUNCH','scope':scope,'segment':segment,
            'pid':p.pid,'argv':args,'slot':key(slot),'at':at()})
        code=p.wait()
    w=store(attempt/'WAIT.json',{'source':'ACTUAL_PARENT_WAIT','scope':scope,'segment':segment,'native_exit':code,
        'pid':p.pid,'launch':start,'stdout':key(attempt/'native.stdout'),'stderr':key(attempt/'native.stderr'),'at':at()})
    print_out({'actual_child_exit':code,'parent_wait':w,'formal_credit':0},code)
assert mode=='read-and-close'
w=key(attempt/'WAIT.json')
assert load(attempt/'WAIT.json')['native_exit']==0
if not (attempt/'NATIVE_TERMINAL_READBACK.json').exists():
    completed=store(attempt/'PRIVATE_COMPLETED.json',{'fixture_only':True})
    release=store(attempt/'SAME_INODE_RELEASE.json',ino|{'source':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','scope':scope,
        'segment':segment,'acquired':True,'closed':True,'parent_wait':w,'completion':completed})
    store(attempt/'NATIVE_TERMINAL_READBACK.json',{'status':'ACTUAL_CROSS26_2017_00_000_008_PARENT_AND_AB_SAME_INODE_CLOSED',
        'scope':scope,'segment':segment,'full_bucket_year':False,'keys':16484,'fixed_HELD_samples':46,'formal_credit':0,
        'native_wait':w,'same_inode_release':release,'completion':completed})
ref=key(attempt/'NATIVE_TERMINAL_READBACK.json')
print_out(load(attempt/'NATIVE_TERMINAL_READBACK.json')|{'native_terminal_readback':ref})
"""


def fence(root):
    def gate(event, args):
        if event.startswith("socket."):
            raise PermissionError("FOLLOWER_FIXTURE_NO_NETWORK")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            F.need(path != F.P.LOCK, "FOLLOWER_FIXTURE_PRODUCTION_LOCK_FORBIDDEN")
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC):
                F.need(path.is_relative_to(root), "FOLLOWER_FIXTURE_PRIVATE_WRITE_ONLY")
        if event in ("os.mkdir", "os.rmdir", "os.remove", "os.rename", "os.link", "os.symlink"):
            for name in args[:2] if event in ("os.rename", "os.link", "os.symlink") else args[:1]:
                F.need(Path(name).resolve().is_relative_to(root), "FOLLOWER_FIXTURE_PRIVATE_MUTATIONS_ONLY")
    sys.addaudithook(gate)


def must_refuse(task, reason):
    try:
        task()
    except ValueError as error:
        F.need(reason in str(error), "WRONG_FIXTURE_REFUSAL:" + str(error))
        return str(error)
    raise ValueError("FOLLOWER_FIXTURE_EXPECTED_REFUSAL_NOT_SEEN")


def scenario(root, name, *, complete=True):
    home = root / name
    home.mkdir()
    entry = home / "fake_native.py"
    entry.write_text(WORKER)
    F.save(home / "mode.json", {"mode": name})
    F.save(home / "precondition.json", {"actual_parent_exit": 0 if complete else 17,
                                      "paired_formal": complete, "fixture_only": True})
    def confirm(fields):
        given = F.exact(fields["precondition"], home / "precondition.json")
        F.need(given["paired_formal"] is True and given["actual_parent_exit"] == 0,
               "FIXTURE_MISSING_OR_NONZERO_REAL_PREDECESSOR")
    return F.Follower(home=home, backend=entry, authorizer=lambda: None, confirm=confirm)


def main():
    root = Path(mkdtemp(prefix="follower-private-", dir=HERE)).resolve()
    fence(root)
    pending = scenario(root, "pending")
    waiting, w = pending.follow(0, 2)
    assert w == 75 and not pending.slot.exists() and not pending.attempt.exists()
    assert F.load(pending.board / "WAITING.json")["actual_exit"] == 75
    early = scenario(root, "failure-before-issue")
    early_refusal = must_refuse(lambda: early.follow(0, 2), "NONZERO_OR_NONACTUAL_PARENT_WAIT")
    absent = scenario(root, "incomplete-predecessor", complete=False)
    absent_refusal = must_refuse(lambda: absent.follow(0, 2), "FIXTURE_MISSING_OR_NONZERO_REAL_PREDECESSOR")
    assert not early.slot.exists() and not early.attempt.exists() and not absent.slot.exists() and not absent.attempt.exists()
    bad = scenario(root, "real-a-failure")
    fail_result, bad_code = bad.follow(0, 2)
    actual_fail = F.load(bad.attempt / "WAIT.json")
    assert bad_code == actual_fail["native_exit"] == 17 and fail_result["status"] == "ACTUAL_2017_NATIVE_PARENT_FAILURE_PRESERVED"
    assert not (bad.board / "FINAL_READBACK.json").exists() and not (bad.attempt / "SAME_INODE_RELEASE.json").exists()
    fail_log = (bad.home / "calls.log").read_text()
    assert "read-and-close" not in fail_log
    old_slot = F.C.pin(bad.slot)
    assert bad.follow(0, 2)[1] == 17 and (bad.home / "calls.log").read_text() == fail_log and F.C.pin(bad.slot) == old_slot
    good = scenario(root, "exact-private-success")
    passed, good_code = good.follow(0, 2)
    good_log = (good.home / "calls.log").read_text().splitlines()
    assert good_code == 0 and passed["status"] == F.CLOSED and good_log == ["preflight", "dispatch", "native-child", "read-and-close"]
    side = F.C.pin(good.board / "FINAL_READBACK.json")
    assert good.follow(0, 2) == (passed, 0) and F.C.pin(good.board / "FINAL_READBACK.json") == side
    assert (good.home / "calls.log").read_text().splitlines() == good_log
    occupied = scenario(root, "preexisting-slot")
    F.save(occupied.slot, {"fixture_only": True})
    claim, code = occupied.follow(0, 2)
    assert code == 75 and claim["status"] == "EXISTING_2017_SLOT_OR_ATTEMPT_WITHOUT_OWN_CLAIM_PRESERVED"
    return {"status": "PRIVATE_FOLLOWER_PENDING_FAILED_COMPLETED_AND_REPEAT_VALIDATED", "fixture_root": str(root),
            "actual_pending_preview_exit": F.load(pending.board / "WAITING.json")["actual_exit"], "no_pending_slot_or_attempt": True,
            "actual_refused_original_preflight": early_refusal, "ready_claim_with_missing_custody_refused": absent_refusal,
            "actual_native_failure_exit": actual_fail["native_exit"], "no_failed_close_or_retry": True,
            "actual_private_dispatch_and_read_close": good_log, "identical_reentry": True,
            "foreign_slot_preserved": claim["status"], "production_lock_opened": False, "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    print(json.dumps(main(), ensure_ascii=False, indent=2))
