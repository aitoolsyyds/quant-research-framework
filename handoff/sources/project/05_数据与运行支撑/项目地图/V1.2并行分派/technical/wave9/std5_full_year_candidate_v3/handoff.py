"""Publish a reproducible schedule and coordinator slot contract."""
import shutil
from common import *
from operate import command


def handoff():
    release=read(RELEASE)
    req=read(REQUEST)
    target=read(match(release["approved_old_target"]))
    days=target["targets"][str(NATIVE)]
    order=offset_order(days)
    summary=[]
    for part,i in zip(release["elapsed_original"],range(0,len(order),MAX_PHASE_BLOCKS),strict=True):
        old_exit=read(match(part["exit"]))
        old_result=read(match(part["result"]))["result"]
        selected=order[i:i+MAX_PHASE_BLOCKS]
        need(old_exit["native_exit"]==0 and old_result["published"]==len(selected) and
             old_result["keys"]==1264*(i+len(selected)),"ORIGINAL_HISTORICAL_RESOURCE_EVIDENCE")
        summary.append(dict(sequence=len(summary)+1,offsets=selected,
                   keys_to_add=1264*len(selected),ends_with_blocks=i+len(selected),ends_with_keys=1264*(i+len(selected)),
                   date_window=[days[selected[-1]],days[selected[0]+3]],historical_wall_s=old_exit["seconds"],
                   historical_sampled_rss_bytes=old_exit["peak_sampled_rss"],historical_inputs=part))
    old_check=read(match(release["original_check_exit"]))
    authority=dict(issuer_chat=MODERATOR,decision="RUN_PRICE265_STD5_V3_NATIVE_YEAR",version=VERSION,
        task=TASK,package=pin(PACKAGE),request=pin(REQUEST),release=pin(RELEASE),expected=pin(EXPECTED),
        scheduler_controls=[pin(CONFIG),pin(POLICY)],target_sha256=req["target_sha256"],output=str(LIVE),lock=file_id(LOCK))
    budget=dict(worker_group_rss_bytes=1<<30,internal_rss_bytes=req["rss_cap"],max_threads=2,
        max_output_bytes=256<<20,max_isolated_interrupted_temporary_bytes=64<<20,reserved_disk_bytes=8<<30,
        free_disk_observed_bytes=shutil.disk_usage(HERE).free,minimum_disk_for_initial_admission=(8<<30)+(256<<20),
        max_new_blocks_per_phase=MAX_PHASE_BLOCKS,phase_timeout_wall_seconds=PHASE_LIMIT,
        original_scheduler_worker_timeout_seconds=7200,minimum_next_phase_remaining_seconds=PHASE_LIMIT+STOP_BUFFER,
        minimum_final_check_remaining_seconds=CHECK_ALLOWANCE+STOP_BUFFER,slot_stop_buffer_seconds=STOP_BUFFER,
        expected_planned_slot_seconds=2700)
    record=dict(status="V3_COORDINATOR_CONTRACT_AND_RUNBOOK_NO_SLOT_ISSUED",scope=dict(year=2010,bucket=3,
        native=NATIVE,observation_days=252,output_components=316,expected_keys=79632,compact_blocks=63),
        exact_slot_fields=authority,required_at_issue=dict(start_at="timezone-aware ISO 8601",
             end_at="timezone-aware ISO 8601",predecessor_release="pin {path,bytes,sha256} of actual controller release proof"),
        slot_file_template=str(SLOTS/"<sha256-of-exact-json-bytes>.json"),
        launch=[str(PY),"-B","-u",str(HERE/"operate.py"),"run-authorized","<slot-sha256>","<inherited-open-fd>"],
        plan=[str(PY),"-B","-u",str(HERE/"operate.py"),"plan"],
        owner_sequence=["Coordinator reads predecessor terminal evidence and confirms the real lock is free.",
          "Coordinator obtains flock on exact existing v12-heavy.lock and passes the already locked open FD to run-authorized.",
          "Wait for native launcher/scheduler exit, read invocations/*/WAIT.json and scheduler proof, then close coordinator descriptor."],
        stop_resume=dict(ordinary="Send TERM to V3 launcher. It forwards to the original scheduler, which interrupts its owned group and records the state. Preserve every COMMIT; wait and release the same lease.",
          next_slot="Issue a new slot JSON and pass new authorised held descriptor to the same command. Immutable scheduler identity remains the same, operate selects original resume for existing SQLite.",
          classification="A native timeout, resource violation, or failed numerical comparison remains a terminal failure pending diagnosis. Do not alter SQLite or auto-reset failed state.",
          orphans="Authenticate scheduler owners from original marker. If an orphan remains, original scheduler recover resolves only its privately owned process groups. Coordinator controls this action and verifies old processes and shared lock release before any fresh launch.",
          orphan_recovery_command=command(CONFIG,POLICY,"recover"),
          bounded_phase_at_most="Resume validates the existing newest-first prefix; interrupted uncommitted temporaries move into private evidence; exact prior commits are hashed again after each normal return."),
        phases=summary,resources=budget,
        historical_seconds=dict(compute_total=sum(x["historical_wall_s"] for x in summary),
             check_original=old_check["seconds"],basis="Old exact native on this machine. The V3 full production time is unmeasured."),
        final_acceptance=["The original scheduler and native validator complete with exit 0 and the real shared FD is closed by its owner.",
             "Original cold checker reconstructs 79,632 keys, original fixed sample count remains zero, and actual source timestamps stay unknown as frozen.",
             "Decimal checks all 252 STD5 values at frozen absolute and relative tolerance.",
             "Expect only the 3 preregistered binary raw changes, and identical business fields, states and source/score clocks for all rows.",
             "Verify each of the 63 native commits, seven compact members per commit, coordinate window and source frame pin. Compare full output with V1 shadow and check non-overlap before deciding formal replacement."],
        source_adoption="Copy only the previously approved exact sealed 192707 input window byte-for-byte; rebind only private checkpoint metadata. D74 country/market payloads and the 12 prepared bodies are excluded by worker guard.",
        broader_migration=["This proves the candidate registration for 192707 only, effective after actual execution and independent moderation.",
             "For other eligible scopes, freeze individual requests, symbol/date allowlists and SQL/output version boundaries. Find each bounded positive exact-flat close window and preregister independent expected differences before re-running.",
             "Preserve the old model and outputs by version, revalidate D74 lineage/clock and value deltas per scope, then let the coordinator decide atomic supersession and refresh of downstream cross-sectional/score derivatives that consumed affected STD5 values.",
             "No bucket-year credit until all frozen natives/keys and original published sample rules pass. Three locations in this native do not measure the full PRICE265 effect."])
    print(encoded(write(HERE/"COORDINATOR_HANDOFF.json",record)).decode())


if __name__=="__main__":
    handoff()
