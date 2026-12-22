"""Verify actual process exits, compare every produced table, and finish the receipt."""
from time import perf_counter

from shared import *


RECORDS = {"cold_prepare":"COLD_PREP.json", "cold_phase":"COLD.json", "hot_prepare":"HOT_PREP.json",
           "hot_phase":"HOT.json", "original_b":"B_READONLY_RESULT.json"}


def ordered_phases():
    order=read(HERE/"ORDER.json")["order"]
    need(order in (["cold","hot"],["hot","cold"]), "ENTIRE_PAIR_ORDER")
    return tuple(case+"_"+stage for case in order for stage in ("prepare","phase"))


def load_runs(names):
    entries = {}
    previous = None
    for name in names:
        witness = read(HERE / "runs" / (name + ".json"))
        need(witness["exit"] == 0 and witness["watchdog"] is None and
             witness["max_sampled_worker_rss"] < MAX_RSS and
             set(witness["thread_environment"].values()) == {2} and witness["memory_cap_bytes"] == MAX_RSS,
             "ACTUAL_SUCCESS_UNDER_SAME_CONFIG " + name)
        need(previous is None or previous <= witness["started_at"], "PROCESSES_MUST_RUN_SERIALLY")
        previous = witness["ended_at"]
        match(witness["stdout"])
        match(witness["stderr"])
        entries[name] = witness
    need(len({w["pid"] for w in entries.values()}) == len(entries), "DISTINCT_REAL_PROCESSES")
    return entries


def compare():
    t = perf_counter()
    req, _, _, native = input_docs()
    audit(req["calendar"]["path"])
    runs = load_runs(ordered_phases())
    cold = read(HERE / "COLD.json")
    hot = read(HERE / "HOT.json")
    need(cold["config"] == hot["config"] and cold["result"] == hot["result"] and
         cold["config"]["offsets"] == list(OFFSETS[PREFIX:PREFIX + NEXT]), "EXACT_PAIRED_DATA_AND_CALC_CONFIG")
    need(cold["active_cache"]["status"] == "DISABLED" and hot["active_cache"]["status"] == "HIT" and
         hot["active_cache"]["fallbacks"] == 0, "EXACT_NATIVE_NO_CACHE_VS_VERIFIED_CACHE")
    reads = {}
    for case, phase in (("cold", cold), ("hot", hot)):
        w = runs[case + "_phase"]
        spot = HERE / ("native_" + case)
        prepared = read(match(phase["prepared_input"], HERE / (case.upper() + "_PREP.json")))
        need(prepared["pid"] == runs[case + "_prepare"]["pid"] and phase["pid"] == w["pid"] and
             phase["pid"] != prepared["pid"], "OUTPUT_TIED_TO_ACTUAL_PREPARE_AND_RESTART")
        current = tree_pins(spot)
        need(all(current.get(k) == v for k, v in prepared["prefix"].items()), "REPLAYED_PREFIX_UNCHANGED " + case)
        computed = [compare_block(spot, offset, native) for offset in OFFSETS[PREFIX:PREFIX + NEXT]]
        need(computed == phase["new_blocks"], "RESTART_OUTPUT_RECHECK " + case)
        journal = match(phase["journal"])
        events = [json.loads(line) for line in journal.read_text().splitlines()]
        need(events[0]["event"] == "START" and events[0]["pid"] == w["pid"] and
             [row["offset"] for row in events if row["event"] == "BLOCK_COMMITTED"] == cold["config"]["offsets"],
             "INDEPENDENT_COMMIT_JOURNAL " + case)
        reads[case] = computed
    result = []
    for cold_block, hot_block in zip(reads["cold"], reads["hot"], strict=True):
        keys = ("offset", "keys", "dates", "states", "row_sha", "accepted_reference", "table_sha_values")
        need(all(cold_block[key] == hot_block[key] for key in keys), "ACTUAL_PHYSICAL_AND_CANONICAL_MATCH")
        result.append({key: hot_block[key] for key in keys} |
                      {"cold_commit": cold_block["current"], "hot_commit": hot_block["current"]})
    need(sum(b["keys"] for b in result) == 15168 and sum(len(b["table_sha_values"]) for b in result) == 84,
         "FULL_NEW_48_DAY_GRID")
    stats = dict(status="PASS", scope=cold["config"], block_count=12, key_count=15168, table_count=84,
                 exact_prefix_each=48, blocks=result, independent_wall_s=perf_counter() - t, pid=os.getpid())
    print(wire(write(HERE / "INDEPENDENT_PAIR.json", stats)).decode())


def finalize():
    runs = load_runs((*ordered_phases(), "pair_readback", "original_b"))
    docs = {name:read(HERE/record) for name,record in RECORDS.items()}
    for name, doc in docs.items():
        need(runs[name]["pid"] == doc["pid"], "ACTUAL_PROCESS_IDENTITY " + name)
    path = HERE / "INDEPENDENT_PAIR.json"
    independent = read(path)
    cold, hot = docs["cold_phase"], docs["hot_phase"]
    hprep = docs["hot_prepare"]
    b = docs["original_b"]
    overlap={name:run["overlapping_process_load"] for name,run in runs.items()}
    for phase in ("cold_phase","hot_phase"):
        need(len(overlap[phase])>=2 and all(runs[phase]["started_at"]<=p["at"]<=runs[phase]["ended_at"]
             for p in overlap[phase]), "DURABLE_OVERLAPPING_HOST_PROCESS_SAMPLES " + phase)
    need(cold["config"] == hot["config"] == independent["scope"] and independent["status"] == "PASS"
         and independent["pid"] == runs["pair_readback"]["pid"]
         and independent["block_count"] == NEXT and independent["key_count"] == 15168 and independent["table_count"] == 84,
         "EXACT_INDEPENDENT_COMPARISON")
    match(hprep["snapshot"])
    need(hprep["snapshot"] == hot["active_cache"]["snapshot_after"] and hot["active_cache"]["write_bytes"] == 0,
         "NO_REWRITE_ON_HOT_RESTART")
    need(b["status"] == "PASS_ORIGINAL_B_CHECKER" and b["fields"]["structure"]["checked"] == 79632
         and b["fields"]["structure"]["differences"] == b["fields"]["numeric"]["checked"] == b["candidate_cache_reads"] == 0
         and b["readonly_clone_files_unchanged"] and b["counts_produced_with_real_cache_blocks"] == NEXT,
         "ACTUAL_COLD_ORIGINAL_B_OVER_PAIR_OUTPUT")
    times = {}
    for case in ("cold", "hot"):
        prep, phase = docs[case + "_prepare"], docs[case + "_phase"]
        times[case] = dict(first_prefix_landing_wall_s=prep["clone_wall_s"],
            prepare_worker_outer_s=runs[case + "_prepare"]["elapsed_s"],
            cache_preparation_wall_s=prep["cache_preparation_wall_s"],
            cache_first_atomic_publication_wall_s=prep["cache_atomic_publication_wall_s"],
            cache_first_bytes=0 if prep["snapshot"] is None else prep["snapshot"]["bytes"],
            restart_setup_wall_s=phase["restart_setup_wall_s"], native_phase_wall_s=phase["native_phase_wall_s"],
            native_phase_cpu_s=phase["native_phase_cpu_s"], in_worker_verification_s=phase["verification_wall_s"],
            restart_worker_outer_s=runs[case + "_phase"]["elapsed_s"], restart_worker_peak_rss=phase["high_water_rss"],
            prepare_worker_peak_rss=prep["high_water_rss"], phase_cache_read_wall_s=phase["active_cache"]["read_wall_s"],
            first_landing_plus_restart_worker_outer_s=runs[case + "_prepare"]["elapsed_s"] + runs[case + "_phase"]["elapsed_s"])
    paired = {}
    for key in ("native_phase_wall_s", "restart_worker_outer_s", "first_landing_plus_restart_worker_outer_s"):
        cv, hv = times["cold"][key], times["hot"][key]
        paired[key] = dict(saved_s=cv-hv, reduction_percent=100*(1-hv/cv))
    execution = {name: dict(process=pin(HERE / "runs" / (name + ".json")), record=pin(HERE / rec),
                            argv=runs[name]["argv"], pid=runs[name]["pid"], exit=runs[name]["exit"])
                 for name,rec in RECORDS.items()}
    report = dict(status="PASS", task_keys=["F03-03"], scope=hot["config"], pair=HERE.name,
        order=read(HERE/"ORDER.json")["order"], exact_prefix_blocks=48, fresh_compared_blocks=12,
        corresponding_fresh_keys=15168, corresponding_physical_files=84, execution=execution,
        cold_cache_activity=cold["active_cache"], hot_cache_activity=hot["active_cache"],
        input_request=hot["config"]["request"], frozen_frame=hot["config"]["frame"],
        handoff_sha=hprep["snapshot"], archive_cache_payload=read(TECH/"wave14/CONTROL.json")["v2_payload"],
        candidate_code={n:pin(SCRIPTS/n) for n in ("active_cache.py","phase_adapter.py","candidate_annual.py","stage.py","managed.py","verify.py","b_readonly.py")},
        measurement=times, paired_delta=paired, independent_pair=pin(path),
        independent_pair_exit=pin(HERE/"runs/pair_readback.json"),
        overlapping_process_load_samples_by_stage={name:len(rows) for name,rows in overlap.items()},
        host_load_measurement="Sampling at intervals of approximately 15 s while each managed worker was active. Other process command arguments were excluded.",
        independent_pair_wall_s=independent["independent_wall_s"], original_B=b["fields"], original_B_hash=b["checker"],
        original_B_read_only_wall_s=b["checker_wall_s"], original_B_peak_rss=b["peak_rss"], independent_B_cache_reads=0,
        definitions=dict(first_landing="Clone the same 48 verified checkpoints. Hot also atomically lands a V3 envelope of the already verified V2 trajectories. Generating those trajectories is outside the timed pair.",
            restart="A separate worker opens the private prefix and really computes the following twelve blocks. No previously generated target block is copied into either phase.",
            limits="One of the alternating-order pairs under naturally varying host load. Cold disables persistent trajectory cache. The operating-system page cache was left in its normal state."),
        remaining=dict(initial_trajectory_build_cost_not_measured=True, fixed_B_numeric_samples_for_native=0,
                       official_acceptance_and_deployment_pending=True, whole_year_or_other_securities_not_measured=True),
        shared_lock_attempts=0, formal_key_count_delta=0, clickup_writes=0, api_used=False)
    print(wire(write(HERE / "RESULT.json", report)).decode())


if __name__ == "__main__":
    action, = sys.argv[1:]
    {"compare": compare, "finalize": finalize}[action]()
