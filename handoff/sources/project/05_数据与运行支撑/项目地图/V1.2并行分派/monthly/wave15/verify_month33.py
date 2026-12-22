"""Read back the real month33 outputs and prepare an in-memory original B admission."""
import json
from pathlib import Path
import sys

from preview import HERE, MONTHLY, M33, checked, now, pin, read, require, seal

W10=MONTHLY/"wave10"
RUN=W10/M33
LOG=HERE/"live_month33"
TABLES={"atoms","dictionaries","facts","states","paths","graphs","derived"}


def main():
    wait=read(LOG/"NATIVE_TERMINAL.json")
    original=read(W10/"RESULT.json")
    scope=read(checked(original["exact_isolated_node"]))
    plan=original["planned"]
    require(wait["scope"]==M33 and wait["native_exit"]==0 and wait["own_subprocess_wait"]
            and wait["real_acquisition"]["acquired_event"]["pid"]==wait["pid"],
            "ORIGINAL_STANDALONE_TERMINAL_NOT_DEFENSIBLE")
    require(wait["pid"] not in wait["after_exit"]["openers"],"MONTH33_OLD_PROCESS_STILL_HOLDS_LOCK")
    native=read(RUN/"VERIFIED.json")
    require(native["scope"]==M33 and native["status"]=="PASS" and native["formal_write"] is False,
            "ORIGINAL_MONTH33_SCOPE_NOT_VERIFIED")
    b=read(checked(native["B_receipt"]))
    ready=read(checked(native["ready"]))
    report=read(checked(native["B_report"]))
    summary=report["years"]["2012"]
    require(ready["task_identity"]==b["task_identity"]==scope["identity"] and b["task_id"]==M33
            and b["complete"] and b["status"]=="passed" and summary==native["B_summary"],
            "FROZEN_RECEIPT_ORIGINS_DO_NOT_MATCH")
    require(summary["full_keys"]==native["new_keys"]==ready["key_count"]==32086 and native["retained_keys"]==0
            and summary["sample_keys"]==1464 and summary["differences"]=={"sample":0,"structure":0}
            and summary["sample_states"]=={"FINITE":1155,"HELD":27,"SOURCE_NULL":282}
            and ready["input_io"]["original_quote_opens"]==0
            and not any(report[k] for k in ("raw_market_opens","A73_quote_payload_opens",
                                            "not_released_results_opened","labels_or_effects")),
            "BUSINESS_COVERAGE_OR_PRECISE_DATA_SCOPE_CHANGED")
    require(native["full_key_sha256"]==b["scope"]["full_key_sha256"]==plan["full_key_sha256"]
            and native["sample_key_sha256"]==b["scope"]["sample_key_sha256"]==plan["B_sample_key_sha256"],
            "FROZEN_SCOPE_DIGEST_MISMATCH")
    exit_pins={}
    for phase, label in (("compute","native_compute"),("check","native_B")):
        e=native[label]["receipt"]
        terminal=read(checked(e))
        require(terminal["phase"]==phase and terminal["native_exit"]==terminal["supervisor_exit"]==0
                and not terminal["reconciled_orphan"] and terminal["attempt"]==1,
                "NO_ORIGINAL_CLEAN_PHASE "+phase)
        for proof in terminal["proofs"].values():
            checked(proof)
        exit_pins[phase]={"ref":e,"adapter_pid":terminal["adapter_pid"],
                          "adapter_start_identity":terminal["adapter_start_identity"],
                          "worker_pid":terminal["supervisor_pid"],"worker_start_identity":terminal["supervisor_start_identity"],
                          "rss_bytes":terminal["peak_group_rss_sampled"],"seconds":terminal["wall_seconds"]}
    require(ready["input_io"]["pid"]==exit_pins["compute"]["adapter_pid"] and
            report["pid"]==exit_pins["check"]["adapter_pid"],"ADAPTER_PROCESS_MISMATCH")

    parts=native["parts"]
    require(len(parts)==18 and set(ref["path"] for ref in parts.values())==
            set(item["path"] for item in ready["commits"]), "SHARD_COMMIT_COVERAGE")
    file_pins={}
    table_count=0
    count=0
    for name, commit_pin in parts.items():
        commit_path=checked(commit_pin)
        commit=read(commit_path)
        require(commit["part"]==name and commit["complete_wire_match"] and set(commit["files"])==TABLES
                and commit_path.is_relative_to(RUN), "PART_CHECKPOINT_CHANGED")
        table_count+=len(commit["files"])
        count+=commit["keys"]
        for ref in (*commit["files"].values(),*commit["coordinate_pins"]):
            p=Path(ref["path"])
            require(p.is_relative_to(RUN),"OUTSIDE_MONTH33_CHECKPOINT_OUTPUT")
            if p in file_pins:
                require(file_pins[p]==ref,"CONFLICTING_PART_REFERENCES")
            else:
                require(checked(ref)==p,"UNREADABLE_SHARD")
                file_pins[p]=ref
    require(table_count==126 and count==32086 and set(parts)=={Path(p["path"]).parent.name for p in ready["commits"]},
            "PART_TOTALS_DISAGREE")

    candidate=read(LOG/"CANDIDATE_B_RECORD.json")
    require(candidate["scope"]==M33 and candidate["formal_keys"]==32086 and candidate["independent_samples"]==1464
            and candidate["native"]["compute"]["exit"]==exit_pins["compute"]["ref"]
            and candidate["native"]["check"]["exit"]==exit_pins["check"]["ref"]
            and candidate["receipt"]==native["B_receipt"],"FORMAL_CANDIDATE_NOT_BOUND_TO_NATIVE")
    sys.path.insert(0,str(MONTHLY/"wave5"))
    from compatibility import publisher
    writer=publisher()
    before=writer.shared.snapshot(writer.shared.CTL)
    included, projected=writer.changes(writer.shared.CTL,before,[candidate])
    after_month=json.loads(projected[writer.L.PROGRESS])[writer.shared.AXIS]
    original_month=json.loads(before["raw"][writer.L.PROGRESS])[writer.shared.AXIS]
    require(included==[M33] and after_month["accepted_keys"]-original_month["accepted_keys"]==32086
            and after_month["accepted_bucket_years"]-original_month["accepted_bucket_years"]==1,
            "ORIGINAL_WRITER_REHEARSAL_NOT_ELIGIBLE")
    replay,extra=writer.changes(writer.shared.CTL,{"raw":projected},[candidate])
    require(replay==[] and extra=={},"DUPLICATE_REPLAY_WOULD_GROW_FORMAL_TOTAL")
    require(writer.shared.snapshot(writer.shared.CTL)["raw"]==before["raw"],"FORMAL_INPUT_MOVED_DURING_REHEARSAL")
    seal(LOG/"READBACK.json",{"status":"PASS_REAL_A_PRODUCTION_AND_INDEPENDENT_B","scope":M33,"at":now(),
          "canonical_task_identity":scope["identity"],"outer_terminal":pin(LOG/"NATIVE_TERMINAL.json"),
          "owner_start_identity":pin(LOG/"ACTUAL_HELD_PROCESS_IDENTITIES.json"),"fully_released_at_outer_exit":not wait["after_exit"]["openers"],
          "phases":exit_pins,"verified":pin(RUN/"VERIFIED.json"),"B_acceptance":native["B_receipt"],
          "B_candidate_record":pin(LOG/"CANDIDATE_B_RECORD.json"),"structure_keys":count,"part_count":len(parts),
          "checkpoint_tables":table_count,"all_unique_file_pins_verified":list(file_pins.values()),
          "fixed_B_summary":summary,"native_input_io":ready["input_io"],"native_B_controls_protected":True,
          "full_key_sha256":native["full_key_sha256"],"sample_key_sha256":native["sample_key_sha256"],
          "original_writer_rehearsal":{"memory_only":True,"before":original_month,"projected":after_month,
                                       "same_record_repeat_added":replay},
          "formal_written":False,"clickup_written":False})
    print(json.dumps(pin(LOG/"READBACK.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
