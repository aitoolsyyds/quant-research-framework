"""Produce the verified native block benchmark and its storage accounting."""
import shutil
from shared import *

ROLES=("cold_244","hot_244","older_240","damaged_240")


def main():
    cold=read(HERE/"COLD_START_RECOVERED_READBACK.json")
    measurements={}
    exits={}
    for name in ROLES:
        e=read(HERE/"runs"/(name+"-exit.json"))
        state=match(e["result"],HERE/"attempts"/name/"RESULT.json")
        x=read(state)
        need(e["exit"]==0 and e["limit"] is None and x["pid"]==e["pid"] and e["peak_worker_rss"]<=MAX_RSS
             and x["native_result"]["complete"] is False and x["production_lock_used"] is False
             and x["new_keys"]==1264,"FOLLOWUP_PRIVATE_WORKER_RESULTS")
        measurements[name]=x
        exits[name]=e
    need(len({cold["pid"],*[x["pid"] for x in exits.values()]})==5,"ACTUAL_DISTINCT_CROSSED_PROCESS_IDS")
    comparison=[]
    all_days=set(cold["proof"]["dates"])
    for expected_off,one,two in ((244,"cold_244","hot_244"),(240,"damaged_240","older_240")):
        baseline,hit=[measurements[key] for key in (one,two)]
        a,b=baseline["proof"],hit["proof"]
        need(all(a[k]==b[k] for k in ("old_commit","canonical","parquet_sha256","dates","states","keys"))
             and a["keys"]==1264 and len(a["parquet_sha256"])==7 and baseline["block"]==hit["block"]==expected_off
             and baseline["trusted_prefix_keys_before"]==hit["trusted_prefix_keys_before"]==1264*OFFSETS.index(expected_off)
             and all_days.isdisjoint(a["dates"]), "ACTUAL_NATIVE_OUTPUT_EQUIVALENCE")
        all_days.update(a["dates"])
        comparison.append(dict(block=expected_off,baseline=one,reopened=two,old_commits=baseline["old_commits"],
            days=a["dates"],key_count=1264,canonical=a["canonical"],parquet_sha256=a["parquet_sha256"],
            states=a["states"],baseline_worker_wall_s=exits[one]["wall_s"],restored_worker_wall_s=exits[two]["wall_s"],
            baseline_native_wall_s=baseline["native_wall_s"],restored_native_wall_s=hit["native_wall_s"],
            baseline_cache_counts=baseline["cache"]["trajectory_counts"],restored_cache_counts=hit["cache"]["trajectory_counts"],
            latest_per_branch_incremental_files_bytes={one:baseline["new_native_files_bytes"],two:hit["new_native_files_bytes"]}))
    need(len(all_days)==12,"THREE_DISJOINT_REAL_BLOCKS")
    compatibility=measurements["older_240"]["cache"]
    corrupted=measurements["damaged_240"]["cache"]
    old_cache=read(HERE/"CONTROL.json")["older_committed_cache"]
    need(measurements["hot_244"]["cache"]["candidate_manifest"]==cold["cache"]["export_manifest"]
         and private_pins(HERE/"products/common")==cold["isolated_product"],"EXACT_NEW_CACHE_AUTHORITY_READBACK")
    for branch,proof_path in (("cached","hot_244"),("cold","cold_244")):
        p=HERE/"products"/branch/"192707/block_244/COMMIT.json"
        match(measurements[proof_path]["proof"]["commit"],p)
    need(compatibility["candidate_manifest"]==old_cache and len(compatibility["restored_prefixes"])==3
         and "corrupt_cache_refusal" in corrupted and "obsolete_schema_refusal" in corrupted
         and corrupted["trajectory_counts"]["ht_builds"]==2 and corrupted["trajectory_counts"]["stc_builds"]==1,
         "CROSS_WAVE_SCHEMA_AND_TESTED_COLD_FALLBACK")
    payload=read(match(cold["cache"]["export_manifest"]))
    older=read(match(old_cache))
    need(payload["payload"]["sha256"]==older["payload"]["sha256"] and payload["expanded_bytes"]==older["expanded_bytes"]
         and cold["new_cache_bytes"]==payload["payload"]["bytes"]+cold["cache"]["export_manifest"]["bytes"]
         and all(measurements[k]["new_cache_bytes"]==0 for k in ROLES),"DETERMINISTIC_SIDECAR_AND_WRITE_ACCOUNTING")
    old_denominator=ROOT/"因子研究与量化选股/技术265进度统计/技术265进度_当前.json"
    jobs=read(old_denominator)["denominator"]["security_years"]
    cache_bytes=cold["new_cache_bytes"]
    fake=sum(ref["bytes"] for d in ("bad_cache","obsolete_cache") for ref in
             private_pins(HERE/"attempts/damaged_240"/d).values())
    size=dict(cached_payload_bytes=payload["payload"]["bytes"],manifest_bytes=cold["cache"]["export_manifest"]["bytes"],
              once_total_persisted_cache_bytes=cache_bytes,uncompressed_bytes=payload["expanded_bytes"],
              further_cache_writes=0,legacy_sidecar_bytes_counted_as_new=0,active_one_measured_bytes=cache_bytes,
              overlap_two_snapshots_measured_bytes=2*cache_bytes,
              retention_scenario_security_years=jobs,all_retained_sample_size_bytes=jobs*cache_bytes,
              scenario_factor_scope="Linear storage scenario at this security-year's observed size; not a universal maximum.",
              filesystem_free_bytes_after=shutil.disk_usage(HERE).free,
              benchmark_extra_fake_old_or_corrupt_bytes_not_production=fake)
    common_elapsed=cold["actual_wall_s"]
    onward_cold=sum(exits[k]["wall_s"] for k in ("cold_244","damaged_240"))
    onward_hot=sum(exits[k]["wall_s"] for k in ("hot_244","older_240"))
    accounting=dict(total_measured_five_workers_s=common_elapsed+sum(x["wall_s"] for x in exits.values()),
         shared_first_cold_block_with_cache_export_s=common_elapsed,
         shared_first_cache_export_wall_s=None,
         next_two_subprocesses_baseline_s=onward_cold,next_two_subprocesses_cached_s=onward_hot,
         three_block_baseline_shared_start_s=common_elapsed+onward_cold,
         three_block_cached_shared_start_s=common_elapsed+onward_hot,
         observed_next_two_wall_saved_s=onward_cold-onward_hot,
         cold_last_contains_invalid_cache_checks_and_fixture_setup=True,
         timings_include_process_start_sealed_frame_and_commit_replay_native_work_compression_and_result_verification=True,
         paired_shared_start_includes_the_common_sidecar_export_for_both_paths=True,full_year_or_multi_native_extrapolated=False)
    handoff=write(HERE/"HANDOFF.json",dict(status="ACTUAL_FULL_BLOCK_CACHE_COMPARISON_READY_FOR_MODERATOR",
          approved_scope="192707 private descending blocks 248,244,240. No production scheduler/lock involvement.",
          implementation=pin(HERE/"native_trial.py"),original_lane_diff=pin(HERE/"PRIVATE_NATIVE_OBSERVER.patch"),
          recovered_new_cache_pin_externally_compared_after_first_reopen=True,
          cache_observer_loads_before_the_original_new_block_rows=True,seed_manifest=cold["cache"]["export_manifest"],
          existing_v2_manifest=old_cache,legacy_v1_status="Real archived V1 schema ID was rejected using an isolated test header. Wave12 V1 never published a valid cache; no migration read is claimed.",
          cold_no_cache_status="Original path completes normally with no sidecar.",
          corrupted_v2="Actual damaged content was refused before native computation and the original cold route committed the same block.",
          limitations=["One matched observation per block. This benchmark spans three 4-session blocks at fixed scope, without a complete original 12-block production phase or full-year run.",
            "Cold block committed successfully before its reporting harness failed. No duplicate compute; the launch retains exit 1 and measured elapsed, with independent artifact readback.",
            "Any future production trial must separately authorize its slot, preserve original output and checker gates, and evaluate full phase RSS with the long committed prefix.",
            "If used, decide cache retention and disposal after acceptance; this candidate does not manage or override production cache files."]))
    packet=dict(status="PASS",task_keys=["F03-03"],scope=dict(native=ID,year=2010,bucket=3,
         common_blocks=1,following_blocks_per_branch=2,distinct_published_reference_keys=3792,
         per_branch_keys_with_shared_first=3792,total_new_cells_physically_emitted_in_five_test_runs=6320,official_added_keys=0),
         evidence=dict(inputs=pin(HERE/"CONTROL.json"),exact_overlapping_prefixes=pin(HERE/"BLOCK_PREFIXES.json"),
            original_annual_scope=pin(V3/"REQUEST.json"),single_endpoint_previous=pin(W12/"RESULT.json"),
            common_start_recovered=pin(HERE/"COLD_START_RECOVERED_READBACK.json"),
            commands_results={n:dict(launch=pin(HERE/"runs"/(n+"-exit.json")),
                 actual_exit=exits[n]["exit"],pid=exits[n]["pid"],result=exits[n]["result"]) for n in ROLES},
            handoff=handoff),
         correctness=dict(first_real_block=cold["proof"],followup_blocks=comparison,
            older_v2_reopened_process=exits["older_240"]["pid"],
            actual_corrupt_refusal=corrupted["corrupt_cache_refusal"],
            obsolete_schema_test=corrupted["obsolete_schema_refusal"],prior_commit_mutations=0),
         timings=accounting,storage=size,peak_sampled_rss_bytes=max(cold["actual_peak_rss"],*[e["peak_worker_rss"] for e in exits.values()]),
         resource_scope=dict(only_one_local_worker=True,thread_cap=2,worker_rss_cap=MAX_RSS,worker_case_limit_s=SECONDS),
         key_check_contract="Canonical row SHA validates all business/clock/state/raw fields; all seven physical Parquet SHA-256 also equal each previously accepted native block.",
         prepared_raw_quote_parts_opened=0,raw_source_frame_allowed_prior_capsule_only=True,shared_lock_attempts=0,
         original_production_cache_writes=0,official_ledger_writes=0,api_calls=0)
    print(wire(write(HERE/"RESULT.json",packet)).decode())


if __name__=="__main__":
    main()
