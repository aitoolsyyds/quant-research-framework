"""Produce the controller runbook and final evidence without touching formal targets."""
import subprocess

from acceptance import *
from rollup import REPORT_JSON,TODO,reporter_revision
from transaction import EVENT,L,WORK

TEST=HERE/"TEST_RESULT_V2.json"


def command_role(role, intake, sha, *tail):
    return [str(PY),"-B","-u",str(HERE/"transaction.py"),role,intake,sha,*tail]


def receipt():
    tests=read(TEST)
    fixture=tests["actual_fixture"]
    checked=tests["verified"]
    need(checked["keys"]==KEYS and checked["commits"]==63 and checked["std"]==252
         and len(checked["changes"])==3 and tests["ledger_private"]["replay_added"]==[],
         "CLONED_TOTALS_AND_TX")
    patch=match(tests["original_reporter_patch"]["patch"])
    check_args=["git","apply","--check",str(patch)]
    confirmed=subprocess.run(check_args,cwd=ROOT,capture_output=True,text=True,check=False)
    need(confirmed.returncode==0,"ORIGINAL_REPORTER_PATCH_CHECK")
    reject_args=command_role("verify",fixture["path"],fixture["sha256"])
    rejected=subprocess.run(reject_args,cwd=ROOT,capture_output=True,text=True,check=False)
    need(rejected.returncode==2 and "LIVE_POSTRUN_INTAKE_REQUIRED" in rejected.stderr,"CLONE_MUST_NOT_ENTER_PUBLIC_ROUTE")
    cli=write(HERE/"CLI_RECEIPT.json",dict(patch_dry_run=dict(argv=check_args,exit=confirmed.returncode,
                 stdout=confirmed.stdout,stderr=confirmed.stderr),fixture_banned_from_live=dict(argv=reject_args,
                 exit=rejected.returncode,stdout=rejected.stdout,stderr=rejected.stderr),formal_write=False))
    native=V3/"state/attempts"/TASK
    mod=V3/"moderator_20261208_1541"
    handoff=write(HERE/"COORDINATOR_HANDOFF.json",dict(status="READY_FOR_COORDINATOR_AFTER_REAL_V3_COMPLETION",
        immutable_scope=dict(security_year=SECKEY,bucket_scope=SCOPE,version=CADENCE,keys=KEYS,
              frozen_observation_dates_sha256=frozen()["job"]["observation_dates_sha256"],blocks=63,independent_std=252),
        operational_order=["Confirm actual V3 terminal compute and check, and original outer wait. Retain real artifacts.",
           "Controller confirms exclusive acquire and close on exactly the original lock inode after the parent wait, and records timestamps and original wait pin.",
           "Write pinned intake bundle inside wave10, execute verify then read-only plan. Verify using live outputs only after final release.",
           "Controller publishes only after independently accepting the report. It uses the existing shared three-file journal.",
           "Apply the TECH265 reporter patch after pin check, refresh from the current official ledger and independently read the same one native-year upgrade."],
        intake_required_fields=dict(issuer_chat=MOD_CHAT,security_year=SECKEY,version=CADENCE,evidence_kind="LIVE_COORDINATOR_POSTRUN",
                 launch=str(mod/"LAUNCH.json"),
                 parent_wait=str(mod/"<ACTUAL_PARENT_WAIT>.json"),
                 lock_release=str(mod/"<ACTUAL_POST_PARENT_LOCK_RELEASE>.json"),
                 wrapper_wait=str(V3/"invocations/<existing-invocation>/WAIT.json"),
                 compute_exit=str(native/"compute-<settled-attempt>/exit.json"),
                 check_exit=str(native/"check-<settled-attempt>/exit.json"),
                 check_receipt=str(native/"check-<settled-attempt>/receipt.json"),
                 ready=str(V3/"outputs/native_year/READY.json")),
        custody_format=dict(pin="All eight file fields are {path,bytes,sha256} for actual immutable files, canonical absolute path.",
             parent_wait=dict(source="OWN_SUBPROCESS_WAIT",exit_code=0,pid="same launch.pid",launch="exact launch pin",
                              exited_at="actual timezone-aware wait time after original scheduler wrapper has returned"),
             lock_release=dict(path=str(LOCK),device="actual launch.lock.device",inode="actual launch.lock.inode",
                  method="EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE",acquired=True,closed=True,
                  acquired_at="actual timezone-aware time at/after original parent wait",closed_at="actual timezone-aware close",
                  native_parent_wait="exact parent_wait pin"),
             proof_source="Use actual coordinator wait result and release probe, not elapsed time or a lockfile being present.",
             original_phase="Read native exit markers, original adapter and supervisor PID/identity/lease chain, original installed task identity and ready hash."),
        commands=dict(verify=command_role("verify","<intake-absolute-path>","<intake-sha256>"),
                      plan=command_role("plan","<intake-absolute-path>","<intake-sha256>"),
                      controller_post=command_role("post-for-controller","<intake-absolute-path>","<intake-sha256>",
                                                  "<controller-grant-absolute-path>","<grant-sha256>")),
        posting_grant=dict(decision="POST_02_PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTANCE",issuer_chat=MOD_CHAT,
                           intake="exact intake pin",security_year=SECKEY,ledger=str(FORMAL),
                           lock_scope="shared three-file ledger writer"),
        posting=dict(security_year_axis=AXIS,event=EVENT,complete_bucket_axis=BUCKET_AXIS,
            original_transaction_module=str(WORK.parent/"ledger.py"),original_shared_writer=str(WORK/"export.lock"),
            fiscal_index="carried byte-for-byte",derived_counts="additional structure keys=0; additional bucket-year keys=0",
            repeat_identical="no-op",different_evidence_for_same_key="reject and preserve both"),
        reporting=dict(original_file=pin(REPORTER),patch=pin(patch),adapter=pin(HERE/"rollup.py"),target_report=pin(REPORT_JSON),
            total_todo=pin(TODO),apply=["git","apply",str(patch)],refresh=[str(PY),"-B",str(REPORTER)],
            maintainability="Patch picks up exactly the new formal axis. Keep wave10 adapter and evidence paths readable. Existing reporter source is version-checked before patch.",
            contract="Original fixed-sample fields preserved. Effective edition coverage shifts one security-year, zero net keys. Old three exceptions remain linked as historical.",
            downstream="Original V1.2 527/578 rollup remains unchanged by native-only supplement; release of the bucket and downstream cross-sectional scores remains a separate acceptance."),
        current_formal_write=False))
    tests_ref=pin(TEST)
    result=dict(status="PASS",delivery_scope="Executable candidate and cloned verification only",task_keys=["F03-03"],
        runtime_status="VERIFY_REAL_TERMINAL_AND_CONTROLLER_ACCEPTANCE_PENDING",
        frozen_key=SECKEY,scope=SCOPE,keys=KEYS,official_structure_delta=0,official_bucket_year_delta=0,
        evidence=dict(handoff=handoff,tests=tests_ref,cli=cli,report_patch=pin(patch),programs=[pin(HERE/name) for name in
                     ("acceptance.py","transaction.py","rollup.py","test_candidate.py","finalize.py")]),
        validation=checked,refusals=len(tests["refusal_cases"]),ledger_rehearsal=tests["ledger_private"],
        effective_report=tests["report"],shared_formal_pins_unchanged_during_test=tests["read_only_shared_ledger_observed_before"]==
            tests["read_only_shared_ledger_observed_after"],
        source_pins=frozen()["refs"],formal_posting_executed=False,shared_production_lock_acquired=False,
        v3_live_state_or_output_written=False,v3_actual_terminal_or_output_opened=False,
        commands=[dict(argv=[str(PY),"-B","-u",str(HERE/"test_candidate.py")],exit=0,evidence=tests_ref),
                  dict(argv=check_args,exit=confirmed.returncode,evidence=cli),
                  dict(argv=reject_args,exit=rejected.returncode,evidence=cli)],
        remaining=["Receive actual V3 terminal proofs and controller post-parent same-inode release.",
                   "Execute verify directly on the sealed real V3 product, then independent controller plan/post beyond this turn.",
                   "Apply the reporter patch only after live acceptance. No whole-bucket credit from this native."])
    print(encode(write(HERE/"RESULT.json",result)).decode())


if __name__=="__main__":
    receipt()
