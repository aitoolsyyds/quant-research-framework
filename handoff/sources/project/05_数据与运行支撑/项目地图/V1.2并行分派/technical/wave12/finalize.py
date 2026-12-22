"""Summarize observed prefix overlap, restored endpoint and recovery."""
from support import *


def main():
    stages=load(HERE/"PREFIX_PROOF.json")
    truth=load(HERE/"SEALED_TRUTH.json")
    producer=load(HERE/"PRODUCER_CHECKPOINT.json")
    restored=load(HERE/"RESTORE_CHECKPOINT.json")
    rollback=load(HERE/"ROLLBACK_CHECKPOINT.json")
    retry=load(HERE/"REPEAT_PUBLISH_CHECKPOINT.json")
    negative=load(HERE/"EXTRA_REJECTIONS_CHECKPOINT.json")
    payload_probe=load(HERE/"PAYLOAD_ONLY_REFUSAL.json")
    need(payload_probe["observed_exception"]=="FileNotFoundError" and payload_probe["tainted_entries"]==0,
         "REAL_PAYLOAD_ONLY_REFUSAL")
    attempts=[load(check_pin(pin(path))) for path in sorted((HERE/"runs").glob("*-exit.json"))]
    need(len(attempts)==5 and all(row["exit"]==0 and row["maximum_sampled_rss"]<=MAX_RSS for row in attempts),
         "ALL_SEPARATE_PRIVATE_PROCESSES_PASSED")
    k1=restored["active_result"]["counts"]
    k2=rollback["active_result"]["counts"]
    day=restored["day"]
    comparison=restored["active_result"]["result"]
    need(day==rollback["day"] and comparison==rollback["active_result"]["result"]==truth["endpoints"][day]
         and comparison["keys"]==316 and not k1.get("ht_builds") and not k1.get("stc_builds")
         and k1["ht_hits"]==4 and k1["stc_hits"]==1 and k2["ht_builds"]==2 and k2["stc_builds"]==1,
         "EXACT_SAME_ENDPOINT_WITH_RESTORATION_AND_COLD_FALLBACK")
    need(stages["exact_prefix_cases"]==15 and stages["shorter_prefix_bars"]==46920
         and len(negative["active_result"]["events"])==5 and
         len(retry["active_result"]["recovered_three_entries"])==3, "BOUNDED_SCOPE_AND_INTERRUPTED_RECOVERY")
    fixture_failure=HERE/"failed_fixture_path_attempt/extra_rejections-exit.json"
    old_fixture=load(fixture_failure)
    fixture_stderr=fixture_failure.with_name("extra_rejections-stderr")
    need(old_fixture["exit"]==1 and 'CACHE/"payload.json"' in fixture_stderr.read_text(),
         "PRESERVE_NEGATIVE_TEST_WIRING_FAILURE")
    first_failure=HERE/"failed_uncompressed_attempt/runs/producer-exit.json"
    prior=load(first_failure)
    stderr=first_failure.with_name("producer-stderr")
    need(prior["exit"]==1 and "CACHE_PAYLOAD_SIZE" in stderr.read_text(),"PRESERVE_FIRST_REAL_FAILURE")
    manifest=producer["active_result"]["manifest"]
    encoded=load(check_pin(manifest))
    timings=dict(endpoint=day,measurement="One same-endpoint matched comparison; restarts start independent Python processes.",
         restored_reuse_wall_s=restored["timing"]["checkout_and_full_endpoint_s"],
         corrupt_rejected_cold_wall_s=rollback["timing"]["checkout_and_full_endpoint_s"],
         restore_input_check_and_load_wall_s=restored["timing"]["restore_s"],
         corrupt_rejected_before_cold_wall_s=rollback["timing"]["restore_s"],
         cold_producer_other_end_wall_s=producer["timing"]["kernel_and_full_endpoint_s"],
         cache_authoring_plus_idempotent_retry_wall_s=producer["timing"]["cache_authoring_and_replay_s"],
         not_an_annual_throughput_estimate=True)
    files=sorted(p.name for p in (OUTPUT/str(N)/"source_frame").iterdir())
    handoff=save(HERE/"HANDOFF.json",dict(status="SCOPED_CROSS_PROCESS_NUMERICAL_CHECKPOINT_CANDIDATE_PASSED",
         starting_inputs=dict(source_frame_files=files,sources_unchanged=True),
         checkpoint=manifest,codec=pin(HERE/"trajectory_cache.py"),persistence="Durably linked pinned gzip payload and associated manifest; exact typed JSON HT/MAMA and explicit STC Bound reconstruction. RSI stays on the original path.",
         next_controlled_trial=["With an independently approved real slot, compare two complete successive native phases for the same scoped 192707 fixture, restoring all four-day compact checkpoint conditions, separately measuring restore/cold and compact replay.",
            "Recheck immutable full original code/source/axis/clock/size pins, same earlier cutoff proof and negative cases. Reopen in a fresh process and preserve both outcomes before discussing a persisted route for other securities.",
            "Keep use inside authorized series and only after publish-side comparison, scoped pin custody, source availability and final cold receipt. The valid cache can read only an exact earlier input prefix.",
            "Expose real hit/build counts at each phase boundary. Decide on performance from measured wall time, memory, disk and recovery rather than extrapolation."],
         original_production_changed=False,official_or_report_changes=0))
    result=dict(status="PASS",task_keys=["F03-03"],version=encoded["schema"],scope=dict(native=N,year=2010,bucket=3,phases=6,
        actual_accepted_reference_keys=632,real_output_keys_added=0),history=dict(stage_input_overlap=pin(HERE/"PREFIX_PROOF.json"),
        exact_stage_prefixes=stages["exact_prefix_cases"],repeat_smaller_kernel_starts_inferred=15,
        short_request_bars_across_three_kernels=46920,existing_source_checkpoint_files=files,
        historical_count_boundary="Only final production phase logged exact HT/STC build counts; other cold starts are derived from code and six captured input scopes."),
        experiments=dict(producer=pin(HERE/"PRODUCER_CHECKPOINT.json"),valid_reopen=pin(HERE/"RESTORE_CHECKPOINT.json"),
            corrupt_cold_fallback=pin(HERE/"ROLLBACK_CHECKPOINT.json"),
            manifest_interruption_recovered=pin(HERE/"REPEAT_PUBLISH_CHECKPOINT.json"),
            extra_wrong_caches_rejected=pin(HERE/"EXTRA_REJECTIONS_CHECKPOINT.json"),
            payload_only_refused=pin(HERE/"PAYLOAD_ONLY_REFUSAL.json"),negative_count=7,
            original_cold_truth=pin(HERE/"SEALED_TRUTH.json"),bounds_and_process_receipts=[pin(path) for path in sorted((HERE/"runs").glob("*-exit.json"))]),
        resource=dict(one_process=True,threads=2,wall_case_limit_seconds=120,worker_rss_limit_bytes=MAX_RSS,
            measured_process_rss_max_bytes=max(r["maximum_sampled_rss"] for r in attempts),
            checkpoint_compressed_bytes=encoded["payload"]["bytes"],checkpoint_expanded_bytes=encoded["expanded_bytes"]),
        exact_correctness=dict(row_digest=comparison["wire_sha256"],states=comparison["states"],output_keys=comparison["keys"],
            input_scope_and_ends=restored["active_result"]["events"][0]["prefixes"],restored_counts=k1,cold_counts=k2),
        direct_timing=timings, preserved_failed_attempt=dict(exit=prior["exit"],stderr=pin(stderr),
              original_receipt=pin(first_failure),recovery="Lossless compression retains payload and certificate structure below the original 24 MiB physical cap."),
        preserved_fixture_path_failure=dict(exit=old_fixture["exit"],receipt=pin(fixture_failure),
              stderr=pin(fixture_stderr),recovery="Corrected mock tamper fixture from uncompressed filename to gzip filename; verified reuse receipt was retained."),
        next_authorized_handoff=handoff,original_code_or_output_write_count=0,official_ledger_writes=0,
        shared_production_lock_attempts=0,raw_price_prepared_body_reads=0,
        api_used=False,whole_year_speedup_verified=False)
    print(wire(save(HERE/"RESULT.json",result)).decode())


if __name__=="__main__":
    main()
