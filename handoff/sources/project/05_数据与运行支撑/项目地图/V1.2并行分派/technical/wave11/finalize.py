"""Join measured evidence and leave a bounded handoff for possible adoption."""
from statistics import median
import sys

from common import *

PROFILE_STATES=("profile_finite_baseline","profile_finite_candidate")


def one_profile(label):
    result=load(HERE/"runs"/label/"RESULT.json")
    funcs=result["data"]["profile"]["watched"]
    prepare,=(v for v in funcs if v["function"][2]=="prepare" and v["function"][0].endswith("/price_native.py"))
    clip,=(v for v in funcs if v["function"][2]=="clip" and v["function"][0].endswith("/production.py"))
    return dict(prepare=prepare,clip=clip,ref=pin(HERE/"runs"/label/"RESULT.json"))


def shorter(bench):
    values=bench["timed_endpoints"]
    wall=[values[name]["wall"] for name in ("baseline","candidate")]
    paired=bench["paired_deltas_wall"]
    return dict(baseline=wall[0],candidate=wall[1],wall_percent=100*(1-wall[1]["median"]/wall[0]["median"]),
                paired_s=paired,median_paired_s=median(paired),faster_pairs=sum(x>0 for x in paired),
                cpu={name:entry["cpu"] for name,entry in values.items()})


def result():
    manifest=load(HERE/"MANIFEST.json")
    cold=load(HERE/"BENCHMARK.json")
    warm=load(HERE/"WARM_BENCHMARK.json")
    cases=[load(HERE/("FLAT_"+edition+".json")) for edition in ("baseline","candidate")]
    need(cases[0]==cases[1] and len(cases[0])==3 and all(row["std_bits"]=="0"*16 and row["keys"]==209 for row in cases[0]),
         "THREE_FIXED_ZERO_CASES_NATIVE_BIT_PATTERN")
    blocks=cold["isolated_runs"]["block"]
    x,y=(blocks[k]["result"]["data"] for k in ("baseline","candidate"))
    need(x["comparison"]==y["comparison"] and x["result"]==y["result"] and x["result"]["keys"]==1264
         and x["result"]["published"]==1 and len(x["comparison"]["parquet"])==7,"REAL_BLOCK_CANONICAL_READBACK")
    a,b=[one_profile(name) for name in PROFILE_STATES]
    need((a["prepare"]["calls"],b["prepare"]["calls"])==(2,1),"ONE_PREPARATION_ELIMINATED")
    negative=load(HERE/"NEGATIVE_RESULT.json")
    need(negative["output_keys"]==0 and negative["observed_native_failure"]=="C94_WINDOW_SHA","TAMPER_REFUSAL")
    measured=load(HERE/"ATTRIBUTION.json")
    receipts=[pin(path) for path in (HERE/"evidence").glob("*.json")]
    need(all(load(checked(r))["exit"]==0 for r in receipts),"NO_UNEXPLAINED_TIMED_FAILURES")
    for key in ("v3_request","v3_release","original_batch","annual_entry","production_carrier","patched_batch","isolated_static_carrier"):
        checked(manifest[key])
    history=load(DIAG)
    prior_segments=history["verified_completed_12_block_runs"]
    ledger=V3/"state/attempts/price265_std5_v3_2010_03_192707/compute-001/worker.log"
    completed=[]
    for line in ledger.read_text().splitlines():
        try:
            e=json.loads(line)
        except ValueError:
            continue
        if "committed_blocks" in e:
            completed.append([e["prior_blocks"],e["committed_blocks"],e["keys"],len(e["opens"])])
    need(len(completed)==6 and completed[-1]==[60,63,79632,0],"ACTUAL_PRIOR_SEGMENT_LOG")
    stop=save(HERE/"FULL_PROFILE_INTERRUPTION.json",dict(status="STOP_AT_SHORT_RESOURCE_BOUNDARY",pid=6960,
           method="SIGTERM to private baseline profile only",exit=143,observed_elapsed_before_stop="01:56",
           full_profile_generated=False,observed_ps=pin(HERE/"profile_baseline_stop_ps.txt"),
           sampled_own_profile=pin(HERE/"LIVE_OWN_PROFILE_SAMPLE.txt"),
           replacement=pin(HERE/"ATTRIBUTION.json"),production_process_affected=False))
    step=[str(PY),"-B","-u",str(HERE/"bench.py")]
    handoff=save(HERE/"HANDOFF.json",dict(status="VERIFIED_COMPONENT_OPTIMIZATION_FULL_NATIVE_GAIN_NOT_ESTABLISHED",
        scope=dict(native=NATIVE,factor_math_unchanged=True,proven_grid="one real native block per side, five cold and five warm A/B pairs, plus boundary probes"),
        patch=manifest["patch"],baseline=manifest["original_batch"],proposed=manifest["patched_batch"],
        static_trial_adapter=manifest["isolated_static_carrier"],
        exact_candidate="The single-day finite path shares the original 200-session packet between the ordinary group and Qlib. Both retain source order, bound input hash, original per-factor dispatch, and output/cold-check code. The multi-endpoint and any recursive-source input path falls back to the original branch.",
        operational_policy="Do not change production based on this result. A future release must register exact new batch/carrier hashes with the original V3 supervisor, use an immutable separate output identity, and recheck full-year and edge cohorts with original checkers.",
        hot_paths=measured["recursive_rank"][:3],next_measurement="Compare the exact same recursive first-build evidence across adjacent native phases. Quantify the savings ceiling before any persistent trajectory candidate; future reuse must bind original kernel, inputs, clocks, bar index, exact certificate/version and resource limits.",
        no_full_year_run=True,reproducible_commands=[step+["profiles_finite"],step+["short"],step+["warm"],step+["attribution"]],
        commands_note="Evidence directories use exclusive new paths. Use an unused wave directory or archive this wave's isolated runs before repeating. It has no production lease entrypoint."))
    receipt=dict(status="PASS",performance_verdict="FINITE_PREPARATION_REDUCED_FULL_NATIVE_THROUGHPUT_GAIN_UNPROVEN",
        task_keys=["F03-03"],scope=dict(native=NATIVE,year=2010,bucket=3,benchmarked_commit_offsets=[248],
                                      actual_new_output_cells_per_edition=1264,production_keys_added=0),
        work_reduction=dict(profile=[a,b],finite_container_sessions=200,per_single_day_prepares=[2,1],
                            per_48_day_phase_finite_prepares_if_same_dispatch=[96,48],
                            formula_evaluation_count_per_mode_unchanged=188),
        timing=dict(cold_finite=shorter(cold),warm_finite=shorter(warm),
                   full_native_block=dict(baseline_wall_s=x["timed_wall_s"],candidate_wall_s=y["timed_wall_s"],
                     baseline_cpu_s=x["timed_cpu_s"],candidate_cpu_s=y["timed_cpu_s"],
                     count_per_side=1,baseline_first=True,gain_claim=False)),
        true_priors=dict(live_diagnostics=pin(DIAG),same_four_phase_results=prior_segments,
                        phase_log=pin(ledger),phase_keys_stages=completed,old_wire=pin(WIRE_BENCH)),
        hotspots=dict(receipt=pin(HERE/"ATTRIBUTION.json"),timed_one_endpoint_wall_s=measured["wall_s"],
                      recursive_s=measured["recursive_total_s"],top_recursive=measured["recursive_rank"][:3],
                      clock_bound=measured["preparations"]),
        evidence=dict(manifest=pin(HERE/"MANIFEST.json"),commands_and_exits=sorted(receipts,key=lambda r:r["path"]),
                      cold=pin(HERE/"BENCHMARK.json"),warm=pin(HERE/"WARM_BENCHMARK.json"),corrupt_checkpoint=pin(HERE/"NEGATIVE_RESULT.json"),
                      flat_bits=[pin(HERE/f"FLAT_{e}.json") for e in ("baseline","candidate")],profile_interruption=stop,
                      candidate=manifest["patched_batch"],patch=manifest["patch"],handoff=handoff),
        acceptance=dict(actual_full_block_grid=x["result"]["keys"],packing_matches_original_v3=x["comparison"],
                        held_missing_late_reasons=cold["isolated_runs"]["cases"]["candidate"]["result"]["data"],
                        actual_source_clock_fields_unchanged=True,blocked_corrupted_source_frame=True),
        resource=dict(concurrency=1,thread_cap=2,rss_cap_bytes=MAX_RSS,
                      max_sampled_rss_bytes=max(load(Path(r["path"]))["observed_peak_rss"] for r in receipts),
                      isolated_timed_case_limit_s=WALL_SECONDS,
                      wall_observations_not_full_year=True),limitations=[
                      "One full-block measurement per edition; full-native elapsed difference is too small to conclude acceleration.",
                      "No full-year, resumed native production, other securities, or total throughput effect was verified.",
                      "A full cProfile run began and was stopped at the short resource boundary; the low-overhead attribution replaced it."],
        production_lock_acquired=False,raw_price_bodies_opened=0,original_releases_or_outputs_changed=False,api_used=False)
    print(raw(save(HERE/"RESULT.json",receipt)).decode())


if __name__=="__main__":
    result()
