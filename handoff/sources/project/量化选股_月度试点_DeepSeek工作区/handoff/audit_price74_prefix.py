"""Read the fixed-seed dispatch ledger and audit full assignment coverage."""

from collections import Counter
import json

from audit_first_fiscal_reuse import ROOT, hash_file
from audit_price74_mcgd_guard import ERROR, MCGD, adjudicate
from candle53_cohort import daily_price_roster
from candle_full_dispatch import atomic_json
from price74_prefix_cohort import SCOPE, pinned_routes, rosters
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import WorkspaceRuntime


def main():
    plan = json.loads(SCOPE.read_bytes())
    scope_hash = hash_file(SCOPE)
    runtime = WorkspaceRuntime()
    routes = pinned_routes(runtime, plan)
    cal = pilot_inputs.calendar()
    dates = sorted(cal)
    memberships, monthly_hashes = rosters(plan, dates, pilot_inputs.delivery_index(dates, cal))
    run_home = ROOT / "runs"
    ledger = run_home / "price74-prefix-progress.json"
    data = ledger.read_bytes()
    progress = json.loads(data)
    expected = {f"price74-timeline-{native}": len(sessions) * 104
                for native, sessions in memberships.items() if sessions}
    sample = "price74-prefix-202501-offset0-n1"
    expected[sample] = plan["months"]["202501"]["sessions"] * 104
    target = sum(expected.values())
    assert len(expected) == progress["expected_shards"] and target == progress["target_keys"] == 52_208_000
    done = progress["completed"]
    failed = progress["failures"]
    assert done.keys() <= expected.keys() and failed.keys() <= expected.keys() and not (done.keys() & failed.keys())
    total, by_source, monthly = Counter(), {sid: Counter() for sid in routes}, Counter()
    pending_receipts = []
    for name, digest in done.items():
        path = run_home / name / "receipt.json"
        assert hash_file(path) == digest
        rec = json.loads(path.read_bytes())
        assert rec["scope_sha256"] == scope_hash and rec["actual_historical_publication_verified"] is False
        assert rec["raw_sha256"] == hash_file(path.with_name("raw.jsonl.gz"))
        assert rec["keys"] == expected[name] == sum(rec["states"].values())
        assert rec["by_source"].keys() == routes.keys()
        count_from_sources = Counter()
        for sid, counts in rec["by_source"].items():
            assert sum(counts.values()) == rec["keys"] // 104 * len(routes[sid]["outputs"])
            by_source[sid].update(counts)
            count_from_sources.update(counts)
        assert count_from_sources == rec["states"]
        if name == sample:
            assert rec["period"] == "202501" and rec["securities"] == 1 and rec["offset"] == 0
            assert daily_price_roster("202501")[1] == rec["roster_sha256"]
            monthly["202501"] += rec["keys"]
        else:
            native = int(name.removeprefix("price74-timeline-"))
            assert rec["native"] == native and rec["target_sessions"] == [d.isoformat() for d in memberships[native]]
            months = {day.strftime("%Y%m") for day in memberships[native]}
            assert rec["roster_sha256"] == {month: monthly_hashes[month] for month in months}
            for day in memberships[native]:
                monthly[day.strftime("%Y%m")] += 104
        total.update(rec["states"])
        kept = {state: count for state, count in rec["states"].items() if state.startswith("HELD")}
        if kept:
            pending_receipts.append({"shard": name, "path": str(path.with_name("raw.jsonl.gz").relative_to(ROOT)),
                                     "sha256": rec["raw_sha256"], "pending": kept})
    assert total == progress["states"] and by_source == progress["by_source"]
    missing = {name: count for name, count in expected.items() if name not in done}
    assert sum(total.values()) + sum(missing.values()) == target
    original = dict(total)
    evidence, corrections = adjudicate(progress, plan, runtime, routes[MCGD])
    if corrections:
        corrected = corrections.total()
        assert corrected <= by_source[MCGD][ERROR] <= total[ERROR]
        total[ERROR] -= corrected
        total["FINITE"] += corrected
        by_source[MCGD][ERROR] -= corrected
        by_source[MCGD]["FINITE"] += corrected
        for receipt in pending_receipts:
            if receipt["shard"] in corrections:
                count = corrections[receipt["shard"]]
                assert receipt["pending"][ERROR] >= count
                receipt["pending"][ERROR] -= count

    result = {"target_keys": target, "verified_shards": len(done), "states": total, "by_source": by_source,
              "uncommitted_shards": missing, "failed_shards": failed, "pending_receipts": pending_receipts,
              "original_shard_states": original,
              "mcgd_guard_add_only_overlay": {"path": str(evidence.relative_to(ROOT)),
                                               "sha256": hash_file(evidence), "keys": corrections.total()},
              "monthly": {period: {"readback_keys": monthly[period], "target_keys": win["sessions"] * 400 * 104}
                          for period, win in plan["months"].items()},
              "scope_sha256": scope_hash, "actual_historical_publication_verified": False}
    path = ROOT / "handoff/日频74项递归Section对账.json"
    atomic_json(path, result)
    assert json.loads(path.read_bytes()) == result
    print({"verified_shards": len(done), "target_keys": target, "states": total,
           "uncommitted_shards": len(missing), "failed_shards": len(failed)}, flush=True)
    return int(bool(missing) or bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
