"""Check prefix boundaries with the retained measured snapshot and exact input pins."""
from resource import RUSAGE_SELF, getrusage

from active_cache import ActiveCache
from phase_adapter import anchor_checker, identity, try_restore
from shared import HERE, ID, MAX_RSS, audit, deps, input_docs, match, need, pin, read, wire, write


def main():
    control = read(HERE / "CONTROL.json")
    request, _, root, _ = input_docs()
    snapshot_pin = read(HERE / "HOT.json")["current_snapshot"]
    snapshot = match(snapshot_pin)
    audit(request["calendar"]["path"])
    run, _, codec = deps()
    annual, carrier, bound, _, targets, days, _ = run.engine("baseline")
    runtime = run.context((annual, carrier, bound, root, targets, days, []))
    api = runtime["api"]
    scope = annual.MATCH.candidate.endpoint_scope(api, runtime["bound"], runtime["prov"], annual.PROFILE)
    cache = ActiveCache(HERE / "cache_hot", identity(request, scope, control["frame"], control["kernel"]))
    expected = control["expected"]
    seed = control["seed"]
    owner = HERE / "native_hot" / str(ID)
    earlier = anchor_checker(owner, ID, root["binding"], control["expected_first_endpoint"])
    at_end = anchor_checker(owner, ID, root["binding"], seed["HT"]["terminal_session"])
    tests = (
        ("exact_earlier_prefix", earlier, expected, None),
        ("anchor_date_itself", at_end, seed, "CACHE_ANCHOR_NOT_COMMITTED"),
        ("truncation_requires_shorter_prefix", earlier, seed, "CACHE_NATIVE_START_OR_TRUNCATION"),
        ("input_prefix_mismatch", earlier, expected | {"STC": expected["STC"] | {
            "input_binary64_sha256": "0" * 64}}, "CACHE_TARGET_INPUT_NOT_EXACT_PREFIX"),
        ("origin_shift", earlier, expected | {"STC": expected["STC"] | {
            "seed_index": expected["STC"]["seed_index"] + 1}}, "CACHE_NATIVE_START_OR_TRUNCATION"),
    )
    observations = {}
    for label, check_anchor, candidate, reason in tests:
        with annual.MATCH.candidate.using_reuse(api, scope) as pool:
            result = try_restore(cache, check_anchor, candidate, seed, pool, codec,
                                 expected_sha256=snapshot_pin["sha256"])
            if reason is None:
                need(result["status"] == "HIT" and len(pool.trajectories) == 3, label)
            else:
                need(result == {"status": "COLD_FALLBACK", "reason": reason} and not pool.trajectories, label)
            observations[label] = result | {"installed_routes": len(pool.trajectories)}
    rss = getrusage(RUSAGE_SELF).ru_maxrss
    need(pin(snapshot) == snapshot_pin and rss < MAX_RSS, "READ_ONLY_SEQUENCE_EDGE_SCOPE")
    result = {"status": "PASS", "snapshot": snapshot_pin, "observations": observations,
              "active_snapshot_unchanged": True, "formulas_recomputed": 0, "peak_rss": rss}
    print(wire(write(HERE / "SEQUENCE_EDGES.json", result)).decode())


if __name__ == "__main__":
    main()
