"""Use the real paired journal on copied books and kill private writers at each boundary."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

ENTRY = Path(__file__).resolve()
HERE = ENTRY.parent
sys.path.insert(0, str(HERE))
import adopt as A
import proof as P
import transaction as T
from contract import DAY, MONTH, REAL_LOCK, pin, read, read_pin
from fiscal_gate import CONTROL


def local_guard(folder):
    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("PRIVATE_NO_NETWORK")
        if event in {"os.rename", "os.remove", "os.rmdir", "os.mkdir"}:
            targets = args[:2] if event == "os.rename" else args[:1]
            for obj in targets:
                target = Path(os.fsdecode(obj))
                if target.is_absolute():
                    assert target.resolve().is_relative_to(folder), target
        if event == "open" and not isinstance(args[0], int):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != REAL_LOCK and (path.suffix != ".lock" or path.is_relative_to(folder)), "PRIVATE_NO_REAL_LOCK"
            if args[2] & (os.O_CREAT | os.O_APPEND | os.O_TRUNC | os.O_WRONLY | os.O_RDWR):
                assert path.is_relative_to(folder) or path == Path(os.devnull), path
    sys.addaudithook(audit)


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False))
    return pin(path)


def rejected(call, reason):
    try:
        call()
    except (AssertionError, ValueError) as error:
        assert reason in str(error), str(error)
    else:
        raise AssertionError("wrong private case accepted:" + reason)


def baseline(raw, control, case):
    ctl = case / "control"
    ctl.mkdir(parents=True)
    for name, body in raw.items():
        (ctl / name).write_bytes(body)
    source = read(P.META)
    closed = save(case / "private-release.json", {"closed_at": datetime.now(timezone.utc).isoformat(), "fixture": True})
    acceptance = save(case / "private-month-acceptance.json", {"fixture": "MONTH"})
    month_control = read_pin(read_pin(source["plans"]["monthly"])["control"])
    month = {"scope": MONTH, "formal_keys": T.KEYS[MONTH], "independent_samples": T.SAMPLES[MONTH],
             "receipt": acceptance, "acceptance": acceptance, "private_fixture": True, "all_keys_independent_arithmetic": False,
             "effects": False, "full_key_sha256": month_control["full_key_sha256"],
             "sample_key_sha256": month_control["sample_key_sha256"]}
    day = {"task_id": DAY, "keys": T.KEYS[DAY], "samples": T.SAMPLES[DAY], "private_fixture": True,
           "calculate_only":True, "effects":False, "efficacy_authorized":False, "all_keys_independent_arithmetic":False,
           "provenance_route":"OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"}
    P.validate_records(month, day)
    wrong = dict(month, scope="month61.31.2018")
    rejected(lambda: P.validate_records(wrong, day), "EXACT_PAIR_SCOPE_AND_COUNTS_REQUIRED")
    rejected(lambda: P.validate_records(month, day | {"samples":1464}), "EXACT_PAIR_SCOPE_AND_COUNTS_REQUIRED")
    rejected(lambda: P.validate_records(month | {"sample_key_sha256":"0"*64}, day), "MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT")
    old_queue = read_pin(source["queue"])
    evidence = {"formal_three_books_before": T.bytes_pins(raw,ctl), "previous_daily_event": old_queue["daily"]["previous_event"],
                "daily_queue": old_queue["daily"]["original_queue"], "same_inode_release":closed, "projected_counts":T.AFTER}
    day_ref = save(case / "private-day-candidate.json", day)
    save(case / "case.json", {"records":[month,day_ref], "evidence": evidence, "actual_source":str(control), "fixture_only":True})
    return ctl, case / "journal"


def interrupt(case, boundary):
    assert case.parent.parent==HERE and case.parent.name.startswith("private-joint-")
    assert case.name in ("event","progress","foreign")
    local_guard(case)
    pair = T.journal_module()
    month, day = pair.writers()
    L = month.L
    info = read(case / "case.json")
    assert info["fixture_only"] is True and boundary in (L.EVENTS,L.PROGRESS)
    ctl, work = case / "control", case / "journal"

    def cut(name):
        if name == boundary:
            save(case / "STOPPED.json", {"before_replace":name,"pid":os.getpid()})
            os.kill(os.getpid(), signal.SIGKILL)

    with L.writer(work):
        T.changes_and_readback(pair,month,day,ctl,work,info["records"],info["evidence"],before_replace=cut)
    raise AssertionError("private actual SIGKILL boundary was not reached")


def normal(case):
    assert case.parent.parent == HERE and case.parent.name.startswith("private-joint-") and case.name == "normal"
    local_guard(case)
    pair = T.journal_module()
    month, day = pair.writers()
    info = read(case / "case.json")
    assert info["fixture_only"] is True
    with month.L.writer(case / "journal"):
        actual = T.changes_and_readback(pair, month, day, case / "control", case / "journal",
                                       info["records"], info["evidence"])
    print(json.dumps(actual, ensure_ascii=False))


def rehearsal(folder):
    pair = T.journal_module()
    month, day = pair.writers()
    L = month.L
    assert month.shared.CTL == CONTROL
    source = month.shared.snapshot(CONTROL)
    raw = source["raw"]
    assert pair.original.totals(source,L,T.MONTH_AXIS,T.DAY_AXIS)==T.BEFORE
    prior = read_pin(pin(HERE / "PRIOR_ACTUAL_READBACK.json"))
    assert prior["status"] == "PREVIOUS_REAL_DAY01_MONTH31_PHYSICAL_AND_FORMAL_REPLAY_PASSED"
    assert prior["official_axes"] == T.BEFORE
    actual_events = [json.loads(line) for line in raw[L.EVENTS].splitlines()]
    previous_receipt = read_pin(prior["formal_final"])
    assert all(actual_events.count(event) == 1 for event in previous_receipt["formal_events"])
    outputs = {}
    for key,boundary in (("event",L.EVENTS),("progress",L.PROGRESS),("foreign",L.PROGRESS)):
        case=folder/key
        ctl,work=baseline(raw,CONTROL,case)
        child=subprocess.run([sys.executable,"-I","-B",str(ENTRY),"interrupt",str(case),boundary],
                             capture_output=True,text=True,check=False,timeout=50)
        stop=read(case/"STOPPED.json") if (case/"STOPPED.json").is_file() else None
        assert child.returncode==-signal.SIGKILL and stop and stop["before_replace"]==boundary, child.stderr
        journal=read(work/"active.json")
        assert journal["tasks"]==T.ORDER and journal["before"]=={f:v["sha256"] for f,v in T.bytes_pins(raw,ctl).items()}
        partial=month.shared.snapshot(ctl)["raw"]
        assert partial[L.INDEX]==raw[L.INDEX] and partial[L.PROGRESS]==raw[L.PROGRESS]
        assert (partial[L.EVENTS]!=raw[L.EVENTS])==(boundary==L.PROGRESS)
        info=read(case/"case.json")
        with L.writer(work):
            if key=="foreign":
                foreign=partial[L.PROGRESS]+b" "
                (ctl/L.PROGRESS).write_bytes(foreign)
                changed=month.shared.snapshot(ctl)
                rejected(lambda:T.changes_and_readback(pair,month,day,ctl,work,info["records"],info["evidence"]),
                         "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                assert month.shared.snapshot(ctl)==changed and read(work/"active.json")==journal
                outputs[key]={"actual_child_exit":child.returncode,"conflict_preserved":True}
                continue
            result=T.changes_and_readback(pair,month,day,ctl,work,info["records"],info["evidence"])
            repeated=T.changes_and_readback(pair,month,day,ctl,work,info["records"],info["evidence"])
            assert result["recovered"]==T.ORDER and result["added"]==[] and repeated["recovered"]==repeated["added"]==[]
            assert result["counts"]==repeated["counts"]==T.AFTER and repeated["repeat_added"]==0
            assert [row["slots"] for row in result["events"]]==[[MONTH],[DAY]]
            end=month.shared.snapshot(ctl)["raw"]
            for key0,val in json.loads(raw[L.PROGRESS]).items():
                if key0 not in (T.DAY_AXIS,T.MONTH_AXIS):
                    assert val==json.loads(end[L.PROGRESS])[key0]
            assert end[L.INDEX]==raw[L.INDEX] and end[L.EVENTS].startswith(raw[L.EVENTS])
            outputs[key]={"actual_child_exit":child.returncode,"pid":stop["pid"],"recovered_once":result["recovered"],
                          "actual_after":result["counts"],"replay_additions":repeated["added"],
                          "exactly_two_contiguous_events":True,"other_axes_and_fiscal_index_unchanged":True}
    fresh = folder / "normal"
    on_disk, journal = baseline(raw, CONTROL, fresh)
    process = subprocess.run([sys.executable, "-I", "-B", str(ENTRY), "normal", str(fresh)],
                             capture_output=True, text=True, check=False, timeout=50)
    assert process.returncode == 0, process.stderr
    added = json.loads(process.stdout)
    saved = month.shared.snapshot(on_disk)
    info = read(fresh / "case.json")
    with L.writer(journal):
        replay = T.changes_and_readback(pair, month, day, on_disk, journal, info["records"], info["evidence"])
    assert added["added"] == T.ORDER and added["recovered"] == [] and added["counts"] == T.AFTER
    assert replay["added"] == replay["recovered"] == [] and month.shared.snapshot(on_disk) == saved
    outputs["normal"] = {"actual_child_exit": process.returncode, "added_once": added["added"],
                         "replay_additions": replay["added"], "actual_after": added["counts"]}
    assert month.shared.snapshot(CONTROL)==source
    return outputs


def private_post_identity(root):
    board = root / "post-identity"
    board.mkdir()
    grant = save(board/"grant.json", {"private_test": True})
    args = [sys.executable,"-I","-B","-c","import time; time.sleep(.4)"]
    def now():
        return datetime.now(timezone.utc).isoformat()
    def process(pid):
        result = subprocess.run(["/bin/ps","-o","pgid=","-o","lstart=","-p",str(pid)],
                                capture_output=True,text=True,check=False)
        out = result.stdout.split(maxsplit=1)
        return (int(out[0]),out[1].strip()) if out else None
    intent = save(board/"POST_INTENT.json", {"argv": args,"job": "private-job","grant": grant,"at": now()})
    stdout, stderr = board/"post.stdout", board/"post.stderr"
    with stdout.open("xb") as out, stderr.open("xb") as err, subprocess.Popen(
        args,stdout=out,stderr=err,start_new_session=True
    ) as child:
        identity = process(child.pid)
        assert identity and identity[0]==child.pid
        launch = save(board/"POST_LAUNCH.json", {"source":"ACTUAL_CHILD_LAUNCH","pid":child.pid,
                     "identity":list(identity),"intent":intent,"at":now()})
        code = child.wait()
    save(board/"POST_WAIT.json", {"source":"ACTUAL_PARENT_WAIT","pid":child.pid,"native_exit":code,"launch":launch,
                                "stdout":pin(stdout),"stderr":pin(stderr),"at":now()})
    with patch.object(A,"post_args",return_value=args):
        with patch.object(A,"post_identity",side_effect=process):
            _, wait=A.read_wait(board,"private-job",grant,1)
            assert wait["native_exit"]==0
        with patch.object(A,"post_identity",return_value=identity):
            rejected(lambda:A.read_wait(board,"private-job",grant,1),"EXACT_FORMAL_PARENT_INTENT_LAUNCH_WAIT_REQUIRED")
        with patch.object(A,"post_identity",return_value=(child.pid,"different-start-time")):
            assert A.read_wait(board,"private-job",grant,1)[1]==wait
    return {"actual_subprocess_exit": code,"same_live_identity_refused":True,"historical_pid_reuse_distinguished":True}


def custody_negative():
    previous = read_pin(pin(HERE / "PRIOR_ACTUAL_READBACK.json"))
    released = read_pin(previous["same_inode_release"])
    lock = {k: released[k] for k in ("path", "device", "inode")}
    wave26 = P.F.LANES / "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"
    old_ref = pin(wave26)
    source_exec = type("ReadableFiscal", (), {"fiscal_custody": staticmethod(lambda *a: {"formal": old_ref})})()
    with patch.object(P.F, "load_source", return_value=source_exec):
        rejected(lambda: P.actual_historical_fiscal(lock, old_ref), "WAVE27_WRONG_ACTUAL_FISCAL130_REFERENCE")
    actual_release, formal = previous["same_inode_release"], previous["formal_final"]
    assert read_pin(actual_release)["closed"] is True and read_pin(formal)["scope"] == ["other39-daily6.01.2024", "month61.31.2018"]
    return {"actual_old_fiscal128_refused_even_with_substituted_metadata": True,
            "previous_actual_release_still_preserved": True, "wrong_bucket_month_and_fixed_sample_rejected": True}


if __name__=="__main__":
    if sys.argv[1:2]==["interrupt"]:
        interrupt(Path(sys.argv[2]),sys.argv[3])
    elif sys.argv[1:2] == ["normal"]:
        normal(Path(sys.argv[2]))
    else:
        negative=custody_negative()
        with TemporaryDirectory(prefix="private-joint-",dir=HERE) as tmp:
            root=Path(tmp)
            local_guard(root)
            results=rehearsal(root)
            post_pid=private_post_identity(root)
        print(json.dumps({"status":"WAVE27_DAY02_MONTH33_PRIVATE_JOURNAL_ACTUAL_KILL_AND_RECOVER",
                          "source_formal_axis_totals":T.BEFORE, "simulated_new_pairs_used_only_in_private_transaction":True,"keys_by_scope":T.KEYS,"fixed_samples_by_scope":T.SAMPLES,
                          "key_total":sum(T.KEYS.values()),"sample_total":sum(T.SAMPLES.values()),
                          "input_rejections":negative,"actual_private_post_identity":post_pid,"journal":results,"actual_shared_books_unchanged":True,
                          "production_lock_opened":False,"formal_written":False},indent=2,ensure_ascii=False))
