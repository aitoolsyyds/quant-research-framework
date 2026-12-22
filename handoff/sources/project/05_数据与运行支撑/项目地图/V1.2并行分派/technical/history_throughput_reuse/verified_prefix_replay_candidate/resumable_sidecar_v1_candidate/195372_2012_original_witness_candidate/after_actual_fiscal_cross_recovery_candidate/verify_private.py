"""Exercise only the new receipt projection boundary under a private root."""
from datetime import datetime, timedelta, timezone
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
spec = spec_from_file_location("_private_recovered_195372_v3", HERE / "controller.py")
ctl = module_from_spec(spec)
spec.loader.exec_module(ctl)
p = ctl.P
private = Path(mkdtemp(prefix="receipt-fixture-", dir=HERE))
old = private / "old"
actual = private / "actual"
post_resume = private / "post-resume.WAIT.json"
official_root = private / "adoption"
program = official_root / "adopt.py"
start_at = datetime(2026, 12, 8, 22, 0, tzinfo=timezone.utc)
result = {}
pids = []


def now(index):
    return (start_at + timedelta(seconds=index)).isoformat()


def save(path, item):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(item, ensure_ascii=False))
    return p.pin(path)


def actual_exit(code):
    with subprocess.Popen([sys.executable, '-I', '-B', '-c', f'raise SystemExit({code})'], cwd=private) as child:
        ret = child.wait(timeout=5)
        assert ret == code
        pids.append({"pid": child.pid, "exit":ret})
        return child.pid, ret


def rejects(name, token, run):
    try:
        run()
    except ValueError as err:
        assert str(err).startswith(token), (name, token, str(err))
        result[name] = str(err)
    else:
        raise AssertionError(name)


assert ctl.ATTEMPT == HERE.parent / "attempt-001" and ctl.ENTRY == HERE / "controller.py"
assert Path(ctl.F.__file__) == HERE.parent / "future.py"
result["original_slot_and_native_sources_retained"] = True
start = save(old / "START.json", {"scope": p.v2.O.FISCAL_SCOPE, "next_cross":"016_024", "pid":4500, "at":now(1)})
old_failure = save(old / "FAILURE.json", {"status":"STOPPED_PRESERVE_ACTUAL_RECEIPTS", "at":now(2)})
postpid, postexit = actual_exit(0)
official_body = {"status":"WAVE27_FISCAL130_READBACK", "scope":p.v2.O.FISCAL_SCOPE}
prefix = "PREPARED_IO_ALLOWLIST_PASSED 709 350760923\nINDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES\n"
stdout = prefix + "OUTPUT_CLOSURE_128_COMMITS_896_PARQUET 797040\n" + json.dumps(official_body)
postref = save(post_resume, {"pid":postpid, "at":now(3), "exit":postexit, "stdout":stdout})
save(actual / "START.json", {"pid":5100, "at":now(4), "post_receipt":postref})
formal = save(official_root / "FINAL_READBACK.json", official_body)
saved_fiscal = save(actual / "FISCAL_POSTED.json", {"at":now(7), "result":formal})
finalpid, finalexit = actual_exit(0)
launch_path = actual / "01-actual-final-readback.LAUNCH.json"
wait_path = actual / "01-actual-final-readback.WAIT.json"
launch = save(launch_path, {"pid":finalpid, "at":now(5), "argv":[str(p.v2.PY),"-I","-B",str(program),"attempt-001","final-readback"]})
wait = {"pid":finalpid, "exit":finalexit, "at":now(6), "launch":launch, "stdout":stdout}
save(wait_path, wait)
terminal = save(private / "cross-terminal.json", {"test_only":True})
projected = {"status":"FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK", "at":now(10),
             "fiscal_formal":formal, "cross_terminal":terminal, "cross_formal_bucket_credit":0}

with patch.multiple(p, OLD=old, ACTUAL=actual, POST_SOURCE=post_resume, POST_PROGRAM=program,
                    OLD_FAILURE_SHA=old_failure["sha256"], POST_SOURCE_SHA=postref["sha256"]), patch.object(p.v2.O, "ADOPT", official_root):
    rejects("failed_old_transition_without_real_recovery_waits", "WAIT_EXACT_WAVE27_CROSS_RECOVERY", p.transition)
    complete = save(actual / "RESULT.json", projected)
    rejects("recovery_only_without_original_projection_waits", "WAIT_EXACT_WAVE27_CROSS_RECOVERY", p.transition)
    full = projected | {"actual_recovery_receipt":complete, "earlier_failure_preserved":old_failure,
                        "actual_post_resume_source":postref}
    final_path = old / "RESULT.json"
    save(final_path, full)
    assert p.transition() == start and p.recovered(start) == p.recovered(start)
    result["actual_path_exact_projection_with_real_log_shape_read_idempotent"] = True
    save(wait_path, wait | {"stdout":json.dumps(official_body)+"\n"+stdout})
    rejects("duplicate_payload_before_terminal_rejected", "UNEXPECTED_WAVE27_ORIGINAL_FORMAL_STDOUT", p.transition)
    save(wait_path, wait)
    fake = save(private / "copied-result.json", projected)
    save(final_path, full | {"actual_recovery_receipt":fake})
    rejects("same_bytes_different_recovery_path", "EXACT_PREDECESSOR_PIN_CHANGED", p.transition)
    save(final_path, full | {"actual_recovery_receipt":complete | {"sha256":"0"*64}})
    rejects("wrong_recovery_SHA", "EXACT_PREDECESSOR_PIN_CHANGED", p.transition)
    save(final_path, full | {"earlier_failure_preserved":old_failure | {"sha256":"1"*64}})
    rejects("wrong_prior_failure_SHA", "WRONG_PRESERVED_FAILURE_OR_RECOVERY_PROJECTION_FIELDS", p.transition)
    save(final_path, full | {"at":now(9)})
    rejects("same_source_with_changed_projection", "WRONG_RECOVERY_PROJECTION_OR_CROSS_CREDIT", p.transition)
    save(final_path, full)
    failpid, failexit = actual_exit(17)
    failedlaunch = save(launch_path, p.read(launch_path) | {"pid":failpid})
    save(wait_path, wait | {"pid":failpid, "exit":failexit, "launch":failedlaunch})
    rejects("actual_subprocess_17_cannot_be_overridden_by_projection", "EXACT_SUCCESSFUL_ORIGINAL_RECOVERY_CHILD_REQUIRED", p.transition)
    launch = save(launch_path, p.read(launch_path) | {"pid":finalpid})
    save(wait_path, wait | {"launch":launch})
    with patch.object(p, "original_cross", return_value={"terminal":terminal, "transition_result":p.pin(final_path)}):
        closed = p.cross_after_wave27({}, {"formal":formal}, start)
        assert closed["actual_recovery"]["actual"] == complete
    result["original_Cross_pointer_required_after_recovery"] = True
    with patch.object(p, "original_cross", return_value={"terminal":fake, "transition_result":p.pin(final_path)}):
        rejects("wrong_cross_terminal_after_passing_original_projection", "RECOVERY_WRONG_ORIGINAL_CROSS_TERMINAL", 
                lambda: p.cross_after_wave27({}, {"formal":formal}, start))
    save(actual / "FAILURE.json", {"status":"preserve", "at":now(11)})
    rejects("second_attempt_failed", "WAIT_ORIGINAL_SUCCESSOR_RECOVERY_FAILURE_REVIEW", p.transition)

out = {"status":"PASS_195372_V3_RECOVERY_PROJECTION_PRIVATE_ONLY", "isolated_root":str(private), "checks":result,
       "true_private_children":pids,"production_lock_opened":False,"production_started":False,"formal_credit":0}
print(json.dumps(out, ensure_ascii=False, indent=2))
