"""Classify unresolved registered seed inputs against the pinned typed snapshot."""

from collections import Counter, defaultdict
import csv
from datetime import date
import json
import math

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster, typed_quotes
from candle_full_dispatch import atomic_json
from price43_finite_cohort import FIELDS, MASK, prepare
from price74_prefix_cohort import SCOPE
from quant_pilot import pilot_inputs


HELD = "HELD_MISSING_REGISTERED_SEED"


def reject_reason(quote, field):
    if quote is None:
        return "NO_TYPED_QUOTE_ON_FROZEN_SEED"
    if quote["field_issue_mask"] & MASK[field]:
        return "FROZEN_SEED_FIELD_MASK_REJECTED"
    value = quote[field]
    if value is None:
        return "FROZEN_SEED_FIELD_NULL"
    if not math.isfinite(value):
        return "FROZEN_SEED_FIELD_NONFINITE"
    if value < 0 or field != "volume" and value == 0:
        return "FROZEN_SEED_FIELD_OUTSIDE_DOMAIN"
    raise AssertionError((quote["source_row_id"], field))


FOLLOW_UP = {
    "LOCAL_EXPLICIT_LISTING_AFTER_SEED": "Only a separately authorized seed policy could produce a value for this fixed-seed route.",
    "FIRST_ARCHIVED_PRICE_AFTER_SEED": "Need an exact existing quote on the frozen seed, or identity and first-trade evidence.",
    "NO_SEED_ROW_INSIDE_REPORTED_COVERAGE": "Need the same-security, same-session source row with the frozen fields and clock.",
    "NO_SEED_ROW_OUTSIDE_REPORTED_LIFE": "Need auditable security life and an exact source row on the frozen seed.",
    "SEED_ROW_FIELD_REJECTED": "Need independent evidence for the rejected field in the existing seed row.",
    "LIFE_BOUNDARY_NOT_UNIQUE_OR_UNKNOWN": "Need unique native security life evidence and an exact seed row.",
}


def listing_evidence(natives):
    base = pilot_inputs.real_pilot.DATA / "Sharadar研究适用性审查_2026-12-01"
    manifest = base / "review_batch_v1_manifest.json"
    path = base / "derived/listing_life_boundaries.csv"
    source, = (item for item in json.loads(manifest.read_bytes())["artifacts"]
               if item["relative_path"] == "derived/listing_life_boundaries.csv")
    assert source["sha256"] == hash_file(path) and source["bytes"] == path.stat().st_size
    by_native = defaultdict(list)
    with path.open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            native = int(row["permaticker"])
            if native in natives:
                by_native[native].append({field: row[field] for field in (
                    "listed_dates", "initiated_dates", "first_price_date", "last_price_date", "start_evidence",
                    "last_trade_exit_dates"
                )})
    return by_native, {"path": str(path), "sha256": source["sha256"], "manifest_sha256": hash_file(manifest)}


def clean_date(value):
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def classify_life(rows, seed, row_present):
    record = rows[0] if len(rows) == 1 else None
    if row_present:
        return "SEED_ROW_FIELD_REJECTED", record
    if record is None:
        return "LIFE_BOUNDARY_NOT_UNIQUE_OR_UNKNOWN", None
    listed = clean_date(record["listed_dates"])
    first = clean_date(record["first_price_date"])
    last = clean_date(record["last_price_date"])
    if record["start_evidence"] == "EXPLICIT_LISTED" and listed and listed > seed and (first is None or first > seed):
        return "LOCAL_EXPLICIT_LISTING_AFTER_SEED", record
    if first and first > seed:
        return "FIRST_ARCHIVED_PRICE_AFTER_SEED", record
    if first and last:
        if first <= seed <= last:
            return "NO_SEED_ROW_INSIDE_REPORTED_COVERAGE", record
        return "NO_SEED_ROW_OUTSIDE_REPORTED_LIFE", record
    return "LIFE_BOUNDARY_NOT_UNIQUE_OR_UNKNOWN", record


def main():
    plan = json.loads(SCOPE.read_bytes())
    progress_path = ROOT / "runs/price74-prefix-progress.json"
    progress = json.loads(progress_path.read_bytes())
    scope_hash = hash_file(SCOPE)
    sample = "price74-prefix-202501-offset0-n1"
    sample_id = daily_price_roster("202501")[0][0]
    entries, seed_members = [], defaultdict(set)
    for shard, digest in progress["completed"].items():
        path = ROOT / "runs" / shard / "receipt.json"
        assert hash_file(path) == digest
        receipt = json.loads(path.read_bytes())
        assert receipt["scope_sha256"] == scope_hash
        if not receipt["states"].get(HELD):
            continue
        native = sample_id if shard == sample else receipt["native"]
        assert shard == sample or shard == f"price74-timeline-{native}"
        for sid, counts in receipt["by_source"].items():
            held = counts.get(HELD, 0)
            if not held:
                continue
            spec = plan["sources"][sid]
            seed = date.fromisoformat(spec["registered_seed"])
            assert held == sum(counts.values()) == receipt["keys"] // 104 * len(spec["components"])
            assert spec["unavailable_seed_action"] == "HOLD_EXACT_KEY_WITHOUT_SUBSTITUTING_FIRST_LOADED_BAR"
            seed_members[seed].add(native)
            entries.append((shard, digest, native, sid, held, seed, spec["required_input_fields"]))

    manifest = pilot_inputs.store_manifest()
    assert manifest["snapshot_id"] == plan["snapshot_id"]
    quotes = {}
    for seed, ids in seed_members.items():
        quotes.update(typed_quotes(sorted(ids), seed, seed, manifest, FIELDS))
    cal = pilot_inputs.calendar()
    ready = pilot_inputs.delivery_index(sorted(cal), cal)
    reasons, by_seed = Counter(), Counter()
    life, life_pin = listing_evidence(set().union(*seed_members.values()))
    buckets, pair_categories = Counter(), {}
    cases = []
    for shard, digest, native, sid, held, seed, fields in entries:
        row = quotes.get((native, seed))
        if row is not None:
            assert row["source_row_id"] is not None and isinstance(row["field_issue_mask"], int)
            assert row["bar_close_at"] == cal[seed][1] and row["available_at"] == ready[seed]
        missing_fields = [field for field in fields if prepare(row, field) is None]
        assert missing_fields
        first_missing = missing_fields[0]
        reason = reject_reason(row, first_missing)
        life_class, life_row = classify_life(life.get(native, []), seed, row is not None)
        pair_categories[native, seed] = life_class
        buckets[life_class] += held
        reasons[reason] += held
        by_seed[seed.isoformat()] += held
        cases.append({"shard": shard, "receipt_sha256": digest, "native": native, "source_id": sid,
                      "seed_session": seed.isoformat(), "keys": held, "first_required_field": first_missing,
                      "reason": reason, "seed_source_row_id": str(row["source_row_id"]) if row else None,
                      "field_issue_mask": row["field_issue_mask"] if row else None,
                      "local_life_class": life_class, "local_life_row": life_row})

    assert reasons.total() == by_seed.total() == buckets.total() == progress["states"].get(HELD, 0)
    assert len(pair_categories) == sum(map(len, seed_members.values()))
    result = {"snapshot_id": manifest["snapshot_id"], "scope_sha256": scope_hash, "covered_completed_shards": len(progress["completed"]),
              "held_keys": reasons.total(), "distinct_security_seed_pairs": sum(map(len, seed_members.values())),
              "reason_counts": reasons, "by_seed_session": by_seed, "cases": cases,
              "local_life_evidence": life_pin,
              "local_life_key_counts": buckets, "local_life_pair_counts": Counter(pair_categories.values()),
              "follow_up_condition": FOLLOW_UP}
    path = ROOT / "handoff/日频递归固定起算日缺失来源对账.json"
    atomic_json(path, result)
    assert json.loads(path.read_bytes()) == result
    print({name: result[name] for name in ("covered_completed_shards", "held_keys", "distinct_security_seed_pairs", "reason_counts", "by_seed_session", "local_life_pair_counts")})


if __name__ == "__main__":
    main()
