"""Launch the original scheduler on read-only fixtures and capture exact refusal codes."""
from datetime import timedelta
import fcntl
import os
from pathlib import Path
import subprocess

from common import *
from operate import FIXTURE_CONFIG, FIXTURE_POLICY, command, worker

EVIDENCE = HERE / "preflight"


def run_case(name, argv, *, expected=0, marker=None, pass_fds=()):
    folder=EVIDENCE/name
    folder.mkdir()
    with (folder/"stdout").open("xb") as out,(folder/"stderr").open("xb") as err:
        result=subprocess.run(argv,stdout=out,stderr=err,pass_fds=pass_fds,check=False)
    text=(folder/"stdout").read_text()+(folder/"stderr").read_text()
    witness=write(folder/"RESULT.json",dict(argv=argv,exit=result.returncode,expected_exit=expected,
                    marker=marker,stdout=pin(folder/"stdout"),stderr=pin(folder/"stderr")))
    need(result.returncode==expected and (marker is None or marker in text),"PREFLIGHT_CASE "+str(witness))
    return witness


def permission_cases():
    missing="0"*64
    pkg=read(PACKAGE)
    req=read(REQUEST)
    canonical=worker("preflight")
    rows=[
        ("accepted_model",canonical,0,"V3_NATIVE_PRODUCTION_RUNTIME_LOADED"),
        ("wrong_request_sha",canonical[:6]+[missing]+canonical[7:],2,"EXACT_REQUEST_SHA"),
        ("wrong_native",canonical[:7]+["192451"]+canonical[8:],2,"EXACT_NATIVE"),
        ("wrong_request_path",canonical[:5]+[str(V2/"REQUEST.json")]+canonical[6:],2,"EXACT_REQUEST_PATH"),
        ("wrong_output_path",canonical[:-1]+[str(V2/"outputs/native_slice")],2,"EXACT_OUTPUT_PATH"),
        ("missing_slot",worker("probe")+[missing],2,"COORDINATOR_SLOT_NOT_ISSUED_OR_HASH"),
        ("direct_compute",worker("compute"),2,"EXACT_NATIVE_OWNER_MODE"),
    ]
    refs=[run_case(name,argv,expected=code,marker=marker) for name,argv,code,marker in rows]
    config=read(CONFIG)
    experimental=config["tasks"][0]
    experimental["outputs"]=[str(V2/"outputs/native_slice")]
    changed=EVIDENCE/"INVALID_PATH_CONFIG.json"
    write(changed,config)
    refs.append(run_case("original_plan_rejects_other_output",command(changed,POLICY,"plan"),
                         expected=2,marker="OUTPUT_OUTSIDE_REGISTERED_ROOT"))
    # Use the original supervisor gates against unrelated private fixture flock objects.
    original=command(FIXTURE_CONFIG,FIXTURE_POLICY,"run")
    fake_lock=EVIDENCE/"private_fixture.lock"
    foreign=EVIDENCE/"different_fixture.lock"
    for file in (fake_lock,foreign):
        file.touch()
    def attempt(name,stream,expected,marker):
        fd=stream.fileno()
        return run_case(name,original+["--production-lease-fd",str(fd),"--production-lease-path",str(fake_lock)],
                        expected=expected,marker=marker,pass_fds=(fd,))
    with fake_lock.open("rb") as held,fake_lock.open("rb") as independent,foreign.open("rb") as wrong:
        refs.append(attempt("wrong_lock_inode",wrong,2,"PRODUCTION_LEASE_FILE_IDENTITY"))
        refs.append(attempt("unheld_descriptor",held,2,"PRODUCTION_LEASE_WAS_NOT_HELD"))
        fcntl.flock(held,fcntl.LOCK_EX|fcntl.LOCK_NB)
        refs.append(attempt("same_inode_wrong_description",independent,2,"PRODUCTION_LEASE_NOT_OWNED_BY_DESCRIPTOR"))
    return refs


def main(part):
    EVIDENCE.mkdir(exist_ok=True)
    if part=="quick":
        refs=[
            run_case("original_plan",command(CONFIG,POLICY,"plan"),marker='"checkpoint"'),
            *permission_cases(),
            run_case("sealed_source_adoption",worker("seed-preflight"),marker="raw_prepared_body_reads"),
            run_case("original_annual_committed_replay",worker("replay"),marker='"resumed":1'),
        ]
        write(EVIDENCE/"QUICK_RESULT.json",dict(cases=refs,production_launched=False,shared_lock_touched=False))
    elif part=="checker":
        fixture_lock=EVIDENCE/"sealed_checker_fixture.lock"
        with fixture_lock.open("a") as fs:
            fcntl.flock(fs,fcntl.LOCK_EX|fcntl.LOCK_NB)
            fd=fs.fileno()
            ref=run_case("original_supervisor_cold_check",command(FIXTURE_CONFIG,FIXTURE_POLICY,"run")+
                         ["--production-lease-fd",str(fd),"--production-lease-path",str(fixture_lock)],
                         pass_fds=(fd,))
        state=read(HERE/"fixture_state/status.json")
        need(state["counts"]["reused"]==1,"ORIGINAL_CHECKER_NOT_REUSED")
        receipts=list((HERE/"fixture_state/attempts"/FIXTURE_TASK).glob("check-*/receipt.json"))
        need(len(receipts)==1,"EXACT_FIXTURE_FINAL_RECEIPT")
        ready=read(receipts[0])
        need(ready["observed"]["counts"]["numeric"]["checked"]==252,"FULL_ZERO_DIFF_CHECK")
        write(EVIDENCE/"CHECKER_RESULT.json",dict(run=ref,receipt=pin(receipts[0]),exit=pin(receipts[0].with_name("exit.json")),
               original_scheduler=pin(SCHEDULER),production_launched=False,shared_lock_touched=False))
    else:
        raise ValueError(part)


if __name__=="__main__":
    import sys
    main(sys.argv[1])
