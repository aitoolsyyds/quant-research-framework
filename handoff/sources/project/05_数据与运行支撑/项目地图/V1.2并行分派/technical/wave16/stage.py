"""Commit identical private starting points, then run each native phase in a fresh process."""
from resource import RUSAGE_SELF, getrusage
from time import perf_counter, process_time

from active_cache import ActiveCache
from phase_adapter import anchor_checker, committed_anchor, identity, try_restore
from shared import *

W14 = TECH / "wave14"


def load_context():
    req, release, root, native = input_docs()
    control = read(W14 / "CONTROL.json")
    result = read(W14 / "RESULT.json")
    match(result["source_binding"], W14 / "CONTROL.json")
    for name in ("active_cache", "phase_adapter"):
        original = match(result["code"][name], W14 / (name + ".py"))
        need(pin(SCRIPTS / original.name)["sha256"] == pin(original)["sha256"], "EXACT_FINAL_WAVE14_CACHE_CODE")
    candidate = match(control["isolated_annual"], W14 / "candidate_annual.py")
    need(pin(SCRIPTS / candidate.name)["sha256"] == pin(candidate)["sha256"], "EXACT_WAVE14_NATIVE_HOOK")
    match(control["request"], V3 / "REQUEST.json")
    match(control["frame"], SOURCE / "window_manifest.json")
    return req, release, root, native, control


def verify_lane(req, release):
    native_runner, _, codec = deps()
    annual, carrier, bound, native_root, targets, days, commits = native_runner.engine("baseline")
    need(bound == req and pin(Path(annual.__file__)) == release["revised_lane"], "EXACT_UNMODIFIED_NATIVE_ENTRY")
    return native_runner, codec, (annual, carrier, bound, native_root, targets, days, commits)


def cache_from_scope(namespace, req, control, native_runner, engine):
    annual = engine[0]
    bound = native_runner.context(engine)
    scope = annual.MATCH.candidate.endpoint_scope(bound["api"], bound["bound"], bound["prov"], annual.PROFILE)
    return ActiveCache(namespace, identity(req, scope, control["frame"], control["kernel"])), bound


def approved_prefix(native):
    allowed = {NATIVE / "coordinate_window.parquet"}
    for ref in native["blocks"][:PREFIX]:
        commit = read(match(ref))
        allowed.update(Path(table["path"]) for table in commit["tables"].values())
    return allowed


def rss():
    value = getrusage(RUSAGE_SELF).ru_maxrss
    need(value < MAX_RSS, "MEASURED_HIGH_WATER_EXCEEDED_1_GIB")
    return value


def prepare(case):
    started = perf_counter()
    req, release, root, native, control = load_context()
    out = HERE / ("native_" + case)
    namespace = HERE / "cache_hot"
    allowed = approved_prefix(native)
    lease = namespace / str(ID) / req["year"] / "writer.lock"
    if case == "hot":
        allowed.add(Path(control["v2_payload"]["path"]))
    opens = audit(req["calendar"]["path"], extra_body=allowed,
                 private_lock=(lease,) if case == "hot" else None)
    t = perf_counter()
    clone_prefix(out, PREFIX, root, native)
    clone_s = perf_counter() - t
    prefix = tree_pins(out)
    t = perf_counter()
    snapshot = publication = None
    publication_s = 0
    if case == "hot":
        runner, codec, engine = verify_lane(req, release)
        store, bound = cache_from_scope(namespace, req, control, runner, engine)
        old = read(match(control["v2_cache"], W12 / "cache/MANIFEST.json"))
        need(old["schema"] == codec.REVISION and old["authority"] == codec.signature(bound)
             and old["payload"] == control["v2_payload"], "EXACT_V2_SEALED_AUTHORITY")
        payload = match(old["payload"], W12 / "cache/payload.json.gz").read_bytes()
        folder = out / str(ID)
        anchor = committed_anchor(folder, OFFSETS[0], ID, root["binding"])
        before_sync = perf_counter()
        publication = store.publish(anchor=anchor, verify_anchor=anchor_checker(folder, ID, root["binding"]),
                                    payload=payload, expanded_bytes=old["expanded_bytes"])
        publication_s = perf_counter() - before_sync
        snapshot = pin(store.active)
        need(publication["changed"] and publication["written_bytes"] == snapshot["bytes"]
             and not store.staged.exists(), "FIRST_ATOMIC_LANDING_AND_EXACT_HANDOFF")
    record = dict(case=case, pid=os.getpid(), committed_from=pin(W14 / "CONTROL.json"),
                  copied_blocks=PREFIX, prefix=prefix, archive_request=control["request"],
                  snapshot=snapshot, publication=publication, clone_wall_s=clone_s,
                  cache_preparation_wall_s=perf_counter() - t if case == "hot" else 0,
                  cache_atomic_publication_wall_s=publication_s, total_wall_s=perf_counter() - started,
                  high_water_rss=rss(), observed_body_paths=sorted(set(opens)))
    print(wire(write(HERE / (case.upper() + "_PREP.json"), record)).decode())


def phase(case):
    started = perf_counter()
    req, release, root, native, control = load_context()
    out = HERE / ("native_" + case)
    opens = audit(req["calendar"]["path"])
    prep_path = HERE / (case.upper() + "_PREP.json")
    prepared = read(prep_path)
    need(prepared["case"] == case and prepared["pid"] != os.getpid() and
         prepared["committed_from"] == pin(W14 / "CONTROL.json") and prepared["archive_request"] == control["request"]
         and prepared["prefix"] == tree_pins(out), "EXACT_48_CHECKPOINTS_FROM_ANOTHER_PROCESS")
    need(not (out / str(ID) / f"block_{OFFSETS[PREFIX]:03d}").exists(), "REQUIRE_ACTUAL_NEW_COMPUTATION")
    native_runner, codec, engine = verify_lane(req, release)
    annual, _, _, _, targets, days, _ = engine
    details = dict(status="DISABLED", read_wall_s=0, installed_routes=0, prefix_before_first_new_block_s=None)
    runner = annual
    kwargs = {}
    if case == "hot":
        import candidate_annual
        runner = candidate_annual
        store, source_context = cache_from_scope(HERE / "cache_hot", req, control, native_runner, engine)
        # Release the source context before the measured calc opens the same frame again.
        del source_context
        snapshot = prepared["snapshot"]
        need(snapshot["path"] == str(store.active), "EXACT_PRIVATE_CACHE_PATH")

        def observe(state, pool, folder, binding, end):
            need(binding == root["binding"] and end in days, "EXACT_NATIVE_CACHE_CALL_SITE")
            if state == "first_miss":
                need(end == control["expected_first_endpoint"], "PRESERVED_FIRST_NEW_ENDPOINT")
                t = perf_counter()
                details["prefix_before_first_new_block_s"] = t - compute_start
                restored = try_restore(store, anchor_checker(folder, ID, binding, end), control["expected"],
                                       control["seed"], pool, codec, expected_sha256=snapshot["sha256"])
                details.update(restored, read_wall_s=perf_counter() - t, installed_routes=len(pool.trajectories))
            else:
                details["counts"] = dict(pool.counts)

        kwargs["cache_probe"] = observe
    else:
        need(prepared["snapshot"] is None, "COLD_ORIGINAL_PATH_REQUIRES_NO_CACHE")

    compute_cpu = process_time()
    compute_start = perf_counter()
    result = runner.run(req, out, appointments=targets["appointments"], targets={ID: days}, stop_after=NEXT, **kwargs)
    compute_s = perf_counter() - compute_start
    compute_cpu = process_time() - compute_cpu
    t = perf_counter()
    need(result == dict(complete=False, published=NEXT, keys=(PREFIX + NEXT) * 1264, opens=[]),
         "EXACT_REAL_NATIVE_12_BLOCK_PHASE")
    after = tree_pins(out)
    need(all(after.get(k) == v for k, v in prepared["prefix"].items()), "PREVIOUS_48_COMMITS_BYTE_STABLE")
    rows = [compare_block(out, offset, native) for offset in OFFSETS[PREFIX:PREFIX + NEXT]]
    if case == "hot":
        counts = details["counts"]
        need(details["status"] == "HIT" and details["installed_routes"] == 3
             and counts.get("ht_hits") == 4 * 4 * NEXT and counts.get("stc_hits") == 4 * NEXT
             and counts.get("ht_builds", 0) == counts.get("stc_builds", 0) == 0
             and pin(store.active) == snapshot and not store.staged.exists(), "EXACT_48_DAY_CACHE_HITS_AND_NO_FALLBACK")
        details.update(fallbacks=0, snapshot_after=pin(store.active), write_bytes=0)
    journal, = out.glob("RUN_*.jsonl")
    events = [json.loads(row) for row in journal.read_text().splitlines()]
    need(events[0]["event"] == "START" and events[0]["pid"] == os.getpid() and
         [e["offset"] for e in events if e["event"] == "BLOCK_COMMITTED"] == list(OFFSETS[PREFIX:PREFIX + NEXT])
         and events[-1] == dict(event="SYNTHETIC_INTERRUPT_AFTER_COMMIT", native=ID, offset=OFFSETS[PREFIX + NEXT - 1]),
         "ACTUAL_NATIVE_JOURNAL_COMMIT_WINDOW")
    measured = dict(status="PASS", case=case, pid=os.getpid(), result=result, new_blocks=rows, journal=pin(journal),
                    config=dict(native=ID, year=req["year"], offsets=list(OFFSETS[PREFIX:PREFIX + NEXT]),
                                request=control["request"], frame=control["frame"], threads=2, cap=MAX_RSS),
                    active_cache=details, prepared_input=pin(prep_path), engine=pin(Path(runner.__file__)),
                    restart_setup_wall_s=compute_start - started, native_phase_wall_s=compute_s, native_phase_cpu_s=compute_cpu,
                    verification_wall_s=perf_counter() - t, high_water_rss=rss(), observed_body_paths=sorted(set(opens)))
    print(wire(write(HERE / (case.upper() + ".json"), measured)).decode())


if __name__ == "__main__":
    action, case = sys.argv[1:]
    need(action in {"prepare", "phase"} and case in {"cold", "hot"}, "EXACT_SINGLE_CASE")
    {"prepare": prepare, "phase": phase}[action](case)
