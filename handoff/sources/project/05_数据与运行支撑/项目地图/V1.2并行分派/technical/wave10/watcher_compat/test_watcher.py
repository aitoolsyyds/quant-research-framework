"""Prove watcher format compatibility with sealed fixture outputs, without opening the lock."""
from copy import deepcopy
from difflib import unified_diff
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from acceptance import *

OUT=Path(__file__).resolve().parent
FIXTURE=HERE/"fixtures/v1_shadow_with_mocked_controller_v2"
COORD=FIXTURE/"coordinator"
OLD_INTAKE=FIXTURE/"INTAKE.json"
PID=100000
AFTER="2026-12-08T06:00:02+00:00"
WAIT="2026-12-08T06:00:01+00:00"


def test():
    old=read(OLD_INTAKE)
    old_proof=verify(OLD_INTAKE,pin(OLD_INTAKE)["sha256"],fixture=FIXTURE)
    source=COORD/"native.stdout"
    source.write_bytes(encode(old["wrapper_wait"])+b"\n")
    wait=COORD/"WAIT.json"
    release=COORD/"RELEASE.json"
    terminal=dict(source="ACTUAL_PARENT_WAIT",pid=PID,native_exit=0,at=WAIT,log=pin(source))
    lock=read(match(old["launch"]))["lock"]
    verdicts=[]

    def case(name,error=None,wait_edits=None,release_edits=None,log_value=None):
        if log_value is not None:
            source.write_bytes(encode(log_value)+b"\n")
        parent=terminal | dict(log=pin(source)) | (wait_edits or {})
        wait.write_bytes(encode(parent)+b"\n")
        new_release=dict(native_wait=pin(wait),lock=lock,same_inode_reacquired_and_closed=True,at=AFTER)
        new_release.update(release_edits or {})
        release.write_bytes(encode(new_release)+b"\n")
        bundle=old | dict(parent_wait=pin(wait),lock_release=pin(release))
        intake=FIXTURE/("WATCHER_"+name+".json")
        ref=write(intake,bundle)
        try:
            report=verify(intake,ref["sha256"],fixture=FIXTURE)
        except (ValueError,OSError) as exc:
            need(error is not None and error in str(exc),"UNEXPECTED_RESULT "+str(exc))
            verdicts.append(dict(name=name,outcome="rejected",reason=str(exc),wait=parent,release=new_release))
            return
        need(error is None,"MISSING_REFUSAL "+name)
        need(report["verified_output"]==old_proof["verified_output"],"COMPAT_IDENTICAL_SEALED_OUTPUT")
        verdicts.append(dict(name=name,outcome="passed",intake=ref,terminal=report["terminal"]))

    case("release_false","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",release_edits={"same_inode_reacquired_and_closed":False})
    case("wait_pid_wrong","ORIGINAL_PARENT_WAIT_PID",wait_edits={"pid":PID+100})
    case("release_before_parent","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",release_edits={"at":"2026-12-08T06:00:00+00:00"})
    case("wrapper_after_parent","NATIVE_WRAPPER_WAIT_DRIFT",wait_edits={"at":"2026-12-08T05:59:59+00:00"})
    case("original_exit_nonzero","ORIGINAL_PARENT_WAIT_REQUIRED",wait_edits={"native_exit":1})
    case("wrong_inode","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",release_edits={"lock":lock|dict(inode=lock["inode"]+1)})
    case("wrong_wait_pin","ACTUAL_POST_PARENT_LOCK_RELEASE_REQUIRED",release_edits={"native_wait":old["parent_wait"]})
    case("wrong_wrapper_pin_in_parent_log","WRAPPER_WAIT_NOT_ATTESTED_BY_PARENT_LOG",log_value=old["check_exit"])
    case("new_format_success",log_value=old["wrapper_wait"])
    diff=OUT/"WATCHER_RECEIPTS_COMPAT.patch"
    before=OUT/"acceptance.before.py"
    after=HERE/"acceptance.py"
    rel=str(after.relative_to(ROOT))
    with diff.open("x") as f:
        f.writelines(unified_diff(before.read_text().splitlines(keepends=True),after.read_text().splitlines(keepends=True),
                                 fromfile="a/"+rel,tofile="b/"+rel))
    main_dir=V3/"moderator_20261208_1541"
    state={name:(pin(main_dir/name) if (main_dir/name).is_file() else None) for name in
           ("LAUNCH.json","WAIT.json","RELEASE.json")}
    report=dict(status="PASS",task_keys=["F03-03"],cases=verdicts,
      original_legacy_format=dict(outcome="passed",intake=pin(OLD_INTAKE),proof=old_proof["terminal"]),
      sealed_fixture_output=dict(keys=old_proof["keys"],blocks=old_proof["verified_output"]["blocks"],
                                 numeric=old_proof["direct_std_samples"]),
      exact_compatibility_patch=pin(diff),active_acceptance=pin(after),superseded_acceptance_archived=pin(before),
      actual_watcher_metadata_at_test_completion=state,live_acceptance_performed=False,formal_write=False,
      real_lock_probe_attempted=False,old_v3_runtime_modified=False,
      command=[str(PY),"-B","-u",str(Path(__file__).resolve())])
    print(encode(write(OUT/"RESULT.json",report)).decode())


if __name__=="__main__":
    test()
