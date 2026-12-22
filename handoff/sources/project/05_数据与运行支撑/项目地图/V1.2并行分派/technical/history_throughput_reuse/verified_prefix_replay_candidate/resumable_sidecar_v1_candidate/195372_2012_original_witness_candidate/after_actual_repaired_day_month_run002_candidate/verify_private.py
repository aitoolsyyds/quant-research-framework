"""Small isolated receipt-chain tests, without a production lease or invocation."""
from datetime import datetime, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_private_repaired_day_v3_195372", HERE / "controller.py")
ctl = module_from_spec(spec)
spec.loader.exec_module(ctl)
p = ctl.P
home = Path(mkdtemp(prefix="day-proof-fixture-", dir=HERE))
base = datetime(2026, 12, 8, 23, 0, tzinfo=timezone.utc)
actual = []
checks = {}


def now(second):
    return (base + timedelta(seconds=second)).isoformat()


def save(path, item):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(item))
    return p.pin(path)


def waited(rc):
    with subprocess.Popen([sys.executable, "-I", "-B", "-c", f"raise SystemExit({rc})"], cwd=home) as child:
        assert child.wait(timeout=5) == rc
        actual.append({"pid":child.pid,"exit":rc})
        return child.pid


def rejects(name, expected, func):
    try:
        func()
    except ValueError as err:
        assert str(err).startswith(expected), (name, expected, str(err))
        checks[name] = str(err)
    else:
        raise AssertionError(name)


assert ctl.HERE == HERE.parent and ctl.ATTEMPT == HERE.parent / "attempt-001" and ctl.ENTRY == HERE / "controller.py"
assert Path(ctl.F.__file__) == HERE.parent / "future.py"
checks["unchanged_original_AB_entry_and_slot"] = True
old = home / "OLD_FAILURE.json"
old_ref = save(old, {"status":"PRESERVE_ACTUAL_RECOVERED_DAY_MONTH_ATTEMPT"})
adopt = home / "adoption_candidate"
job = home / p.JOB_NAME
final_path = adopt / "FINAL_READBACK.json"
board = adopt / "post-001"
outer = home / "controller_after_cross_run_002"
preserved = home / "controller_after_cross_run_001"
preserved_fail = save(preserved/"FAILURE.json", {"fixture":True})
preserved_stage = save(preserved/"01-stage.WAIT.json", {"exit":2,"at":now(3),"stdout":json.dumps({
    "reason":"PRESERVE_EXISTING_DIFFERENT_RECEIPT:BOUND_QUEUE.json","production_started":False,
    "production_lock_opened":False,"issued":False})})
cross = {"terminal":save(home/"cross_terminal.json",{"fixture":True}),
         "release":save(home/"cross_release.json",{"fixture":True}),"closed_at":now(3)}
fiscal = save(home / "fiscal.json", {"fixture":True})
pid = waited(0)
native = save(job / "WAIT.json", {"pid":pid,"native_exit":0})
term = save(job / "NATIVE_TERMINAL_READBACK.json", {"fixture":True})
release = save(job / "SAME_INODE_RELEASE.json", {"closed_at":now(6),"fixture":True})
day = {"parent":native,"terminal":term,"release":release,"closed_at":now(6)}
event = [{"fixture":"month"},{"fixture":"daily"}]
books = {"fixture_book":save(home/"fixture_book.json",{"readback":True})}
body_ref = save(adopt / "FORMAL_POST.json", {"counts":p.v2.DAY_COUNTS,"parent_actual_wait":native,
                    "same_inode_release":release,"events":event})
grant = save(adopt/"GRANT.json", {"pair":p.v2.DAY_SCOPE})
argv = [str(p.v2.PY), "-I", "-B", str(adopt/"adopt.py"), "post-for-coordinator", "--job", p.JOB_NAME,
        "--grant", grant["path"], "--grant-sha256", grant["sha256"], "--attempt", "1"]
intent = save(board/"POST_INTENT.json", {"argv":argv,"job":p.JOB_NAME,"grant":grant,"at":now(7)})
child = waited(0)
launch_path = board / "POST_LAUNCH.json"
launch = save(launch_path, {"source":"ACTUAL_CHILD_LAUNCH","intent":intent,"at":now(8),"pid":child,"identity":[child]})
stdout = save(board/"post.stdout", {"status":"NATIVE_PAIR_FORMAL_READBACK_PASSED","formal_post":body_ref,"repeat_added":0})
stderr = save(board/"post.stderr", {})
waitfile = board/"POST_WAIT.json"
waited_body = {"source":"ACTUAL_PARENT_WAIT","pid":child,"launch":launch,"at":now(9),"native_exit":0,"stdout":stdout,"stderr":stderr}
formal_wait = save(waitfile, waited_body)
final = {"status":"NATIVE_PAIR_FORMAL_READBACK_PASSED","formality":"private","scope":p.v2.DAY_SCOPE,
         "native_wait":native,"native_readback":term,"same_inode_release":release,"fiscal_final":fiscal,"cross_predecessor":cross,
         "post_wait":formal_wait,"formal_grant":grant,"formal_post":body_ref,"counts":p.v2.DAY_COUNTS,"formal_events":event,
         "formal_books":books,"at":now(9)}
base_proof = {"latest_required_owner":"DAY02_MONTH33","day02_month33":day,"cross016_024":cross,
              "latest_required_same_inode_release":release,"wave27":{"formal":fiscal},"current_books":books,
              "minimum_new_slot_start":now(9)}


def with_final(value):
    return base_proof | {"day02_month33_formal_if_present":{"ref":save(final_path,value)}}


with patch.multiple(p, ADOPT=adopt, JOB=job, FINAL=final_path, OUTER=outer, OLD_FAILED=old, OLD_FAILED_SHA=old_ref["sha256"],
                    FAILED_REPAIRED_OUTER=preserved, FAILED_REPAIRED_OUTER_SHA=preserved_fail["sha256"],
                    FAILED_REPAIRED_STAGE_SHA=preserved_stage["sha256"]):
    rejects("keeps_waiting_without_actual_repaired_formal", "WAIT_REPAIRED_DAY02_MONTH33", p.predecessor)
    data = with_final(final)
    rejects("day_formal_without_outer_projection_still_waits", "WAIT_REPAIRED_DAY02_MONTH33", p.predecessor)
    save(outer/"START.json", {"at":now(4),"pid":pid,"pair":p.v2.DAY_SCOPE})
    actual_outer = {"status":"DAILY02_MONTH33_NATIVE_AND_FORMAL_READ_BACK","job":p.JOB_NAME,"pair":p.v2.DAY_SCOPE,
                    "formal":data["day02_month33_formal_if_present"]["ref"],"cross_terminal":cross["terminal"],
                    "counts":p.v2.DAY_COUNTS,"at":now(10)}
    save(outer/"RESULT.json", actual_outer)
    with patch.object(p.v3, "predecessor", return_value=data):
        checked = p.predecessor()
        assert checked["repaired_day_controller_adoption"]["actual_formal_parent"] == formal_wait
        assert checked["minimum_new_slot_start"] == now(10)
        assert checked == p.predecessor()
    checks["exact_private_formal_release_redundant_readback"] = True
    with patch.object(p, "FAILED_REPAIRED_STAGE_SHA", "1"*64):
        rejects("run001_old_failure_drift_refuses_run002", "EXACT_REPAIRED_RUN001_PRESTAGE_FAILURE_REQUIRED",
                lambda:p.formal_day_custody(data))
    save(outer/"RESULT.json", actual_outer | {"formal":fiscal})
    rejects("outer_projection_to_wrong_formal", "EXACT_REPAIRED_DAY_OUTER_CONTROLLER_RESULT_REQUIRED", lambda:p.formal_day_custody(data))
    save(outer/"RESULT.json", actual_outer)
    save(outer/"FAILURE.json", {"status":"preserve"})
    rejects("current_outer_failure_preserved", "WAIT_REPAIRED_DAY02_MONTH33_ORIGINAL_CONTROLLER_FAILURE_REVIEW", p.predecessor)
    (outer/"FAILURE.json").rename(outer/"FIXTURE_FAILURE_TESTED.json")
    old_release = with_final(final | {"same_inode_release":cross["release"]})
    rejects("old_cross_inode_release_cannot_replace_day_close", "EXACT_REPAIRED_DAY_FINAL_NATIVE", lambda:p.formal_day_custody(old_release))
    wrong_cross = with_final(final | {"cross_predecessor":cross | {"terminal":fiscal}})
    rejects("wrong_cross_terminal", "EXACT_REPAIRED_DAY_FINAL_NATIVE", lambda:p.formal_day_custody(wrong_cross))
    wrong_books = with_final(final | {"formal_books":{}})
    rejects("changed_current_three_books", "EXACT_REPAIRED_DAY_FORMAL_COORDINATOR", lambda:p.formal_day_custody(wrong_books))
    badpid = waited(19)
    badlaunch = save(launch_path, {"source":"ACTUAL_CHILD_LAUNCH","intent":intent,"at":now(8),"pid":badpid,"identity":[badpid]})
    badpost = save(waitfile, waited_body | {"launch":badlaunch,"native_exit":19,"pid":badpid})
    bad = with_final(final | {"post_wait":badpost})
    rejects("actual_failed_post_19_cannot_offer_tech_slot", "EXACT_REPAIRED_DAY_FORMAL_COORDINATOR", lambda:p.formal_day_custody(bad))

print(json.dumps({"status":"PASS_195372_REPAIRED_DAY_GATE_PRIVATE","private":str(home),"checks":checks,"actual_waits":actual,
                  "production_lock_opened":False,"production_started":False,"formal_credit":0},ensure_ascii=False,indent=2))
