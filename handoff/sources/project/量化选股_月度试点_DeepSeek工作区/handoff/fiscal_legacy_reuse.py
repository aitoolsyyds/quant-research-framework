"""Adopt 2021 fiscal values only after current roster, cutoff and arithmetic checks."""

from collections import Counter, defaultdict
from datetime import timedelta
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path

from audit_first_fiscal_reuse import INDEX, ROOT, hash_file, independent_match, result_key, to_time


MIXED_GROUP = "B_OSAP_MIXED_QUARTER"


def checked(path, pin):
    body = path.read_bytes()
    assert len(body) == pin["bytes"]
    assert sha256(body).hexdigest() == pin["sha256"], path.name
    return body


def expected_rows(period, plan, sample_pin, ready):
    target, sources = set(plan["targets"]), set(plan["sources"])
    prior_cutoff = to_time(plan["decision_at"]) + timedelta(seconds=1)
    independent = ready["months"][period]["expected_rows"]
    expected = {}
    for pin in (sample_pin, independent):
        body = checked(Path(pin["path"]), pin)
        with gzip.open(BytesIO(body), "rt") as stream:
            for row in map(json.loads, stream):
                if row["security_id"] in target and row["source_id"] in sources:
                    assert row["period_id"] == period and to_time(row["signal_available_at"]) == prior_cutoff
                    key = result_key(row)
                    assert key not in expected and key[2] == "raw_exact"
                    expected[key] = {name: row[name] for name in ("project_version", "state", "raw_exact")}
    assert len(expected) == len(target) * len(sources)
    return expected, independent


def load_reuse(period, plan, frozen, codec, sample):
    cutoff = to_time(plan["decision_at"])
    prior_cutoff = cutoff + timedelta(seconds=1)
    audit_path = ROOT / "handoff/财报目标窗口旧结果复用审计.json"
    audit = json.loads(audit_path.read_bytes())
    assert hash_file(INDEX) == audit["source_index_sha256"]
    clock = audit["months"][period]
    assert to_time(clock["target_cutoff"]) == cutoff and to_time(clock["prior_cutoff"]) == prior_cutoff
    assert clock["lineage_boundary"]["lineage_rows_in_old_only_second"] == 0
    assert clock["lineage_boundary"]["modeled_next_session_closes_in_old_only_second"] == 0
    archive, = [r for r in json.loads(INDEX.read_bytes())["pairs"].values() if period in r["months"]]
    verification = archive["recovery"]["verification"]
    assert verification["sha256"] == clock["source_receipt_sha256"]
    old = json.loads(checked(Path(verification["path"]), verification))
    assert old["task_id"] == archive["task_id"] and old["prespecified_differences"] == 0
    assert old["native"]["compute"]["exit_code"] == 0

    ready_path = ROOT / "runs" / f"fiscal-independent-cohort-{period}/oracle-source-clock/READY.json"
    ready = json.loads(ready_path.read_bytes())
    assert to_time(ready["inputs"]["target_archive_cutoff"]) == cutoff
    expected, independent = expected_rows(period, plan, sample, ready)
    pins = {Path(p["path"]): p for p in old["payload_pins"] if f"/period={period}/" in p["path"]}
    target_buckets = {int(native.split(":")[1]) % 64 for native in plan["targets"]}
    buckets = sorted({p.parent for p in pins if p.name == "facts.parquet" and
                      int(p.parent.name.split("=")[1]) in target_buckets})
    used = defaultdict(dict)
    seen = set()
    rejected = Counter()
    used_facts = {}
    for bucket in buckets:
        tables = codec.read_tables(bucket, lambda path: checked(path, pins[path]))
        decoder = codec.Decoder(tables)
        fact_path = bucket / "facts.parquet"
        for fact in tables["facts"]:
            key = result_key(fact)
            if key not in expected:
                continue
            assert key not in seen and fact["period_id"] == period
            assert to_time(fact["signal_available_at"]) == prior_cutoff
            seen.add(key)
            if fact["project_version"] != frozen[key[1]]["current_version"]:
                rejected["VERSION"] += 1
                continue
            wanted = expected[key]
            assert wanted["project_version"] == fact["project_version"]
            latest = to_time(fact["latest_input_available_at"])
            if fact["state"] not in {"FINITE", "SOURCE_NULL"}:
                rejected["HELD"] += 1
                continue
            if ((latest is None and fact["state"] == "FINITE") or (latest is not None and latest > cutoff)
                or fact["actual_available_at"] is not None or fact["actual_published_at"] is not None):
                rejected["CLOCK"] += 1
                continue
            outcome = independent_match(fact, wanted)
            if outcome.endswith("difference"):
                rejected[outcome] += 1
                continue
            row = decoder.expand(fact)
            assert row["origin"] == "REAL" and result_key(row) == key
            assert row["actual_available_at"] is None and row["actual_published_at"] is None
            row["signal_available_at"] = cutoff.isoformat()
            row["archive_reuse"] = {"prior_signal_at": prior_cutoff.isoformat(), "source_table": str(fact_path),
                                    "source_sha256": pins[fact_path]["sha256"], "match": outcome}
            used[key[0]][key[1]] = row
            used_facts[str(fact_path)] = pins[fact_path]["sha256"]

    mixed = {card["source_id"] for card in plan["operator_cards"] if card["group"] == MIXED_GROUP}
    assert len(mixed) == 8
    for by_source in used.values():
        retained = by_source.keys() & mixed
        if retained != mixed:
            for sid in retained:
                del by_source[sid]
            rejected["MIXED_LANE_REQUIRES_COMPLETE_INPUT_GROUP"] += len(retained)
    total = sum(len(by_source) for by_source in used.values())
    assert len(expected) == total + rejected.total() + len(expected.keys() - seen)
    evidence = {"keys": total, "rejected": dict(rejected), "missing_old_keys": len(expected.keys() - seen),
                "source_receipt": verification, "old_fact_tables": used_facts, "independent": independent,
                "frozen_sample": sample, "cutoff_audit_sha256": hash_file(audit_path)}
    return used, evidence
