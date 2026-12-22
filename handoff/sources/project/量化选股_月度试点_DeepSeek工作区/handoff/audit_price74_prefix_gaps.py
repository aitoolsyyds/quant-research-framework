"""Verify the first missing input in a previously valid frozen daily prefix."""

from collections import Counter, defaultdict
from datetime import date
import gzip
import json

from audit_first_fiscal_reuse import ROOT, hash_file
from audit_price74_seed_sources import clean_date, listing_evidence, reject_reason
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from price43_finite_cohort import FIELDS, prepare
from price74_prefix_cohort import SCOPE
from quant_pilot import pilot_inputs


STATUS = "SOURCE_NULL"
GAP = "REQUIRED_PREFIX_GAP_NO_RESET"
WARMUP = "INSUFFICIENT_DECLARED_SEED_WARMUP"


def main():
    plan = json.loads(SCOPE.read_bytes())
    scope_sha = hash_file(SCOPE)
    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    cal = pilot_inputs.calendar()
    days = sorted(cal)
    positions = {day: i for i, day in enumerate(days)}
    clocks = pilot_inputs.delivery_index(days, cal)
    progress = json.loads((ROOT / "runs/price74-prefix-progress.json").read_bytes())
    groups, artifacts = defaultdict(Counter), {}
    phase_states = Counter()
    for shard, digest in progress["completed"].items():
        entry = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(entry) == digest
        report = json.loads(entry.read_bytes())
        assert report["scope_sha256"] == scope_sha
        expected = report["states"].get(STATUS, 0)
        if not expected:
            continue
        raw = entry.with_name("raw.jsonl.gz")
        assert hash_file(raw) == report["raw_sha256"]
        tally = Counter()
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            for line in stream:
                if STATUS not in line:
                    continue
                row = json.loads(line)
                if row["state"] != STATUS:
                    continue
                sid = row["source_id"]
                spec = plan["sources"][sid]
                assert row["project_version"] == spec["definition_version"] and row["seed_date"] == spec["registered_seed"]
                assert row["component_id"] in spec["components"] and row["raw"] is None
                seed = date.fromisoformat(row["seed_date"])
                target = date.fromisoformat(row["period_id"])
                assert row["signal_available_at"] == clocks[target].isoformat()
                reason = row["reason"]
                if reason == GAP:
                    native = int(row["security_id"].removeprefix("SHARADAR:"))
                    assert shard == f"price74-timeline-{native}" or shard == "price74-prefix-202501-offset0-n1"
                    gap = date.fromisoformat(row["first_invalid_session"])
                    field = row["required_field"]
                    assert seed < gap <= target and field in spec["required_input_fields"]
                    groups[shard, native, gap][field] += 1
                else:
                    assert reason == WARMUP
                    assert positions[target] - positions[seed] + 1 < spec["minimum_prefix_bars"]
                tally[reason] += 1
        assert tally.total() == expected
        phase_states.update(tally)
        artifacts[shard] = {"receipt_sha256": digest, "raw_sha256": report["raw_sha256"], "states": dict(tally)}
    assert phase_states.total() == progress["states"].get(STATUS, 0)

    cases, by_reason, life_categories = [], Counter(), Counter()
    quote_cases = defaultdict(set)
    for _, native, gap in groups:
        quote_cases[gap].add(native)
    life, life_pin = listing_evidence(set().union(*quote_cases.values()))
    for gap, ids in sorted(quote_cases.items()):
        dates = days[max(0, positions[gap] - 1):positions[gap] + 6]
        quotes = typed_quotes(sorted(ids), dates[0], dates[-1], manifest, FIELDS)
        for (shard, native, flagged_day), fields in groups.items():
            if flagged_day != gap:
                continue
            row = quotes.get((native, gap))
            if row is not None:
                assert row["source_row_id"] is not None and row["bar_close_at"] == cal[gap][1]
                assert row["available_at"] == clocks[gap]
            field_reasons = {}
            for field, keys in fields.items():
                assert prepare(row, field) is None
                reason = reject_reason(row, field).replace("FROZEN_SEED", "POST_SEED_GAP")
                by_reason[reason] += keys
                field_reasons[field] = {"reason": reason, "keys": keys}
            observed = [session.isoformat() for session in dates if (native, session) in quotes]
            life_rows = life.get(native, [])
            local = life_rows[0] if len(life_rows) == 1 else None
            previous = days[positions[gap] - 1]
            ends_here = (local is not None and row is None
                         and clean_date(local["last_price_date"]) == previous
                         and clean_date(local["last_trade_exit_dates"]) == previous
                         and observed == [previous.isoformat()])
            classification = "STARTS_AFTER_LOCAL_LAST_TRADE" if ends_here else "POST_SEED_GAP_CAUSE_UNCONFIRMED"
            life_categories[classification] += fields.total()
            cases.append({"shard": shard, "native": native, "first_gap": gap.isoformat(),
                          "local_life_class": classification, "local_life_row": local,
                          "source_row_id": str(row["source_row_id"]) if row is not None else None,
                          "source_field_issue_mask": row["field_issue_mask"] if row is not None else None,
                          "calendar_window_with_snapshot_rows": observed, "fields": field_reasons})
    assert by_reason.total() == life_categories.total() == phase_states[GAP]
    result = {"snapshot_id": manifest["snapshot_id"], "scope_sha256": scope_sha,
              "covered_shards": len(progress["completed"]), "source_null_states": phase_states,
              "first_gap_reasons": by_reason, "local_life_key_counts": life_categories,
              "local_life_evidence": life_pin, "cases": cases, "artifacts": artifacts}
    path = ROOT / "handoff/日频递归起算后行情缺口对账.json"
    atomic_json(path, result)
    assert json.loads(path.read_bytes()) == result
    print({"covered_shards": result["covered_shards"], "source_null_states": phase_states,
           "first_gap_reasons": by_reason, "local_life_key_counts": life_categories,
           "native_session_pairs": sum(map(len, quote_cases.values()))})


if __name__ == "__main__":
    main()
