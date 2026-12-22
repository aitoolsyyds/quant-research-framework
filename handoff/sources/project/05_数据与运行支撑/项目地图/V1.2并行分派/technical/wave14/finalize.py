"""Summarize the actual complete phase, cache lifecycle and independent B evidence."""
from shared import *


def main():
    named={"baseline":HERE/"BASELINE.json","hot":HERE/"HOT.json",
           "bad":HERE/"BAD.json","b_readonly":HERE/"B_READONLY_RESULT.json",
           "pinned_reopen":HERE/"PINNED_REOPEN.json","sequence_edges":HERE/"SEQUENCE_EDGES.json"}
    records={}
    runs={}
    run_paths={key:HERE/"runs"/(key+".json") for key in named}
    run_paths["b_readonly"]=HERE/"runs/b_readonly_retry.json"
    for key,path in named.items():
        witness=read(run_paths[key])
        expected_exit = 1 if key == "hot" else 0
        need(witness["exit"]==expected_exit and witness["watchdog"] is None and witness["max_sampled_worker_rss"]<MAX_RSS,
             "COMPLETED_WATCHDOG_STAGE "+key)
        records[key]=read(path)
        runs[key]=witness
    a,b,f,c=[records[k] for k in ("baseline","hot","bad","b_readonly")]
    ctrl=read(HERE/"CONTROL.json")
    life=read(HERE/"lifecycle/RESULT.json")
    need(b["status"]=="COMMITTED_12_CACHED_TRIAL_BLOCKS_READ_BACK_AFTER_RECEIPT_ASSERTION"
         and b["observed_process_elapsed_s"]==runs["hot"]["elapsed_s"]
         and b["observed_rss_sampled"]==runs["hot"]["max_sampled_worker_rss"]
         and b["native_phase_elapsed_s"] is None and b["captured_cache_hits"] is None,
         "MEASURED_WORKER_TIMING_WITH_ORIGINAL_RECEIPT_FAILURE")
    custody=records["pinned_reopen"]
    edges=records["sequence_edges"]
    fabricated=read(HERE/"admission/RESULT.json")
    need(custody["observed_file"]==b["current_snapshot"] and custody["scope"]["loaded"]==3
         and custody["read_only_state_preserved"] and fabricated["valid_internal_digest_did_not_authorize_tamper"],
         "ACTUAL_SHA_HANDOFF_AND_COHERENT_TAMPER_REJECTED")
    need(edges["status"]=="PASS" and edges["snapshot"]==b["current_snapshot"]
         and edges["active_snapshot_unchanged"] and edges["formulas_recomputed"]==0
         and len(edges["observations"])==5
         and edges["observations"]["exact_earlier_prefix"]["installed_routes"]==3
         and all(v["installed_routes"]==0 and v["status"]=="COLD_FALLBACK"
                 for k,v in edges["observations"].items() if k!="exact_earlier_prefix"),
         "EXACT_ACTUAL_SNAPSHOT_SEQUENCE_BOUNDARIES")
    need(a["result"]==b["result"]==dict(complete=False,published=12,keys=75840,opens=[])
         and len(a["new_blocks"])==len(b["new_blocks"])==12 and
         [row["offset"] for row in b["new_blocks"]]==list(OFFSETS[PREFIX:PREFIX+NEXT]),"EXACT_MATCHED_NATIVE_PHASE")
    comparisons=[]
    for x,y in zip(a["new_blocks"],b["new_blocks"],strict=True):
        need(all(x[k]==y[k] for k in ("offset","dates","keys","states","row_sha","table_sha_values","accepted_reference")),
             "ACTUAL_PHASE_NATIVE_EQUIVALENCE")
        comparisons.append(dict(offset=y["offset"],dates=y["dates"],keys=y["keys"],
            cold_commit=x["current"],hot_commit=y["current"],archived_commit=y["accepted_reference"],
            canonical=y["row_sha"],identical_physical_table_count=len(y["table_sha_values"])))
    diff=f["new_blocks"][0]
    need(diff["table_sha_values"]==b["new_blocks"][0]["table_sha_values"] and
         diff["row_sha"]==b["new_blocks"][0]["row_sha"] and f["result"]["published"]==1
         and f["cache"]["cache_read"]["status"]=="COLD_FALLBACK" and f["cache"]["replacement"]["changed"]
         and c["fields"]["structure"]["checked"]==79632 and c["candidate_cache_reads"]==0,
         "ACTUAL_CORRUPT_REBUILD_AND_COLD_B")
    need(life["actual_child_exit"]==72 and life["same_owner_child_exit"]==75
         and life["other_native_child_exit"]==0 and life["read_only_bytes_unchanged"]
         and life["idempotent_repeat"]["written_bytes"]==0 and c["readonly_clone_files_unchanged"],"ACTUAL_LIFECYCLE")
    cold_wall = runs["baseline"]["elapsed_s"]
    hot_wall = runs["hot"]["elapsed_s"]
    timing=dict(cold_native_s=a["cold_elapsed_before_verification_s"],cached_native_s=None,
         elapsed_delta_s=cold_wall-hot_wall,percent_reduction=100*(1-hot_wall/cold_wall),
         cold_whole_worker_s=cold_wall,cached_whole_worker_s=hot_wall,
         in_process_hot_hits=None,exact_sha_reopen_wall_s=runs["pinned_reopen"]["elapsed_s"],
         corruption_first_block_wall_s=f["elapsed_s"],cold_B_checker_wall_s=c["checker_wall_s"],
         one_pair_at_exact_same_48_block_prefix=True,whole_security_year_gain_unmeasured=True)
    memory=dict(worker_cap=MAX_RSS,threads=2,cold_actual_rss=a["peak_rss"],
                cold_sampled_rss=runs["baseline"]["max_sampled_worker_rss"],
                cached_sampled_rss=runs["hot"]["max_sampled_worker_rss"],
                corrupt_rebuild_rss=f["peak_rss"],B_cold_rss=c["peak_rss"])
    old_size=read(W12/"RESULT.json")["resource"]["checkpoint_compressed_bytes"]
    size=dict(wave12_gzip_payload_bytes=old_size,one_active_hot_file_bytes=b["current_snapshot"]["bytes"],
        hot_cache_file_writes_in_stage=0,migrate_written_once_bytes=b["cache_seed"]["written_bytes"],
        recovery_replacement_written_bytes=f["cache"]["replacement"]["written_bytes"],
        maximum_scope_bytes_one_current_plus_staged=(24<<20)*2+(64<<10)*2,steady_namespace_securities_independent=True)
    details=dict(status="ISSUES",candidate_equivalence="PASS",task_keys=["F03-03"],
         public_scope=dict(native=ID,year=2010,bucket=3,replayed_existing_blocks=48,replayed_existing_keys=60672,
             compared_new_native_blocks=12,compared_new_native_keys=15168,first_new_offset=56,last_new_offset=12,
             tested_corrupt_replacement_blocks=1,formal_added_keys=0),
         code=dict(review=pin(HERE/"CANDIDATE_REVIEW.md"),active_cache=pin(HERE/"active_cache.py"),
            phase_adapter=pin(HERE/"phase_adapter.py"),isolated_diff=ctrl["patch"],
            active_cache_benchmark_revision=pin(HERE/"active_cache.benchmark_revision.py"),
            phase_adapter_benchmark_revision=pin(HERE/"phase_adapter.benchmark_revision.py"),
            original_annual=ctrl["original_annual"],original_B=ctrl["original_checker"]),
         experiments={n:dict(actual_record=pin(named[n]),execution=pin(run_paths[n]),argv=runs[n]["argv"],
                              real_exit=runs[n]["exit"],pid=runs[n]["pid"]) for n in named},
         lifecycle=pin(HERE/"lifecycle/RESULT.json"),prior_work=pin(W13/"RESULT.json"),source_binding=pin(HERE/"CONTROL.json"),
         hot_receipt_failure=dict(actual_exit=1,stderr=b["receipt_failure"],journal=b["journal"],
            preserved_test_runner=pin(HERE/"cached.before_counter_receipt_fix.py"),
            corrected_test_runner=pin(HERE/"cached.py"),limitations=b["limitation"],
            corrected_runner_used_in_corruption_lane=True,corrected_runner_full_phase_not_repeated=True),
         b_first_attempt=dict(execution=pin(HERE/"runs/b_readonly.json"),
            stderr=pin(HERE/"runs/b_readonly.stderr"),resolution="Load the exact pinned original checker by filename."),
         admission=dict(read_embedded_pin_and_exact_handoff_sha=True,coherently_rehashed_tamper_rejected=pin(HERE/"admission/RESULT.json"),
                        completed_actual_hot_snapshot_reopened_with_final_SHA_gate=True,
                        actual_snapshot_read_only_endpoint_and_prefix_negative_cases=pin(named["sequence_edges"]),
                        full_phase_used_benchmark_gate_followed_by_exact_SHA_gate_on_same_unchanged_snapshot=True,
                        timing_adjusted_for_followup_SHA_probe=False),
         measurements=timing,memory=memory,storage=size,matching_blocks=comparisons,
         corruption=f["cache"],independent_B=dict(checker=ctrl["original_checker"],cache_reads=0,original_structure_checked=79632,
          fresh_candidate_blocks_in_the_readonly_assembled_view=12,original_predeclared_samples_for_this_native=0,
          numeric_scope="Physically identical Parquet and canonical wire for all 12 tested blocks. Original independent B structural contract uses no original frozen numeric samples for this security."),
         next_release_boundary="Preflight authorized supervisor slot, exact active native/year ownership, and publication-side known SHA for the cache handoff, then require independent B before moderator adoption. No annual or cross-security performance projection.",
         produced_shared_lock_attempts=0,formal_source_or_cache_write_count=0,official_ledger_write_count=0,api_used=False)
    print(wire(write(HERE/"RESULT.json",details)).decode())


if __name__=="__main__":
    main()
