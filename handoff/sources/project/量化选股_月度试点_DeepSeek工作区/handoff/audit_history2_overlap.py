"""Reconcile prior RDAbility and MeanRankRevGrowth evidence to Nasdaq 400 keys."""

from collections import Counter, defaultdict
from datetime import timedelta
from decimal import Decimal
import gzip
import json
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_first_fiscal_reuse import ROOT, hash_file, to_time
from calculation527.catalog import registry
from cross_reference_audit import month_roster
from firmage_cohort import checked
from quant_pilot.price265_workspace import load_module


BASE = ROOT.parent / "因子研究与量化选股"
ARCHIVE = BASE / "Goal接手推进_2026-12-03/history2_full_history_collection_v1"
TYPED = BASE / "本地自动流水线_2026-12-03/history2_checkpoint_runtime_v2/typed.py"
OUT = ROOT / "handoff/历史研发两项目标池旧证据.json"


def payload(typed, reference):
    path = checked(reference)
    with gzip.open(path, "rt", encoding="utf-8") as source:
        return typed.unpack(json.load(source))["rows"]


def key(row):
    return row["source_id"], row["security_id"]


def run():
    final = ARCHIVE / "FINAL_ROOT_ACCEPTANCE.json"
    assert hash_file(final) == "83ee4b96e66e0b7b09084a02554528a0ee06e9828a6add1d1096bd120cdc6974"
    assert hash_file(TYPED) == "864a7514ce529842095eb5f9f5fcc2429046547f1b074e4559c19678c868284b"
    typed = load_module("_workspace_history2_wire", TYPED)
    metadata = json.loads(final.read_text())
    old = json.loads(checked(metadata["evidence"][0]).read_text())
    defs = {sid: cfg["current_version"] for sid, cfg in registry() if cfg["family"] == "HISTORY2"}
    assert defs == {sid: cfg["base_project_version"] for sid, cfg in metadata["versions"].items()}
    months = {}
    totals, reasons = defaultdict(Counter), defaultdict(Counter)
    for record in old["records"]:
        month = record["month"]
        if not "202101" <= month <= "202512":
            continue
        ids, roster_digest = month_roster(month)
        targets = {f"SHARADAR:{pid}" for pid in ids}
        scope = ROOT / "runs" / f"pilot6-{month}-delayed-v1" / "receipt.json"
        cutoff = to_time(json.loads(scope.read_text())["cutoff"])
        compare = json.loads(checked(record["comparison"]).read_text())
        assert compare["status"] == "CHECKED" and not compare["differences"]
        docs = {ref["path"].split("/")[-1]: ref for ref in record["payloads"]}
        actual = payload(typed, docs[f"{month}.rows.json.gz"])
        expect = payload(typed, docs[f"{month}.json.gz"])
        assert len(actual) == record["keys"] and len(expect) == record["samples"] == 48
        samples = {key(row): row for row in expect}
        assert len(samples) == len(expect)
        assert sum(row["value_status"] == "FINITE" for row in expect) == compare["report"][month]["finite_compared"]
        wanted = {(sid, security) for sid in defs for security in targets}
        observed = {}
        counts = defaultdict(Counter)
        for row in actual:
            k = key(row)
            if k not in wanted:
                continue
            assert k not in observed
            observed[k] = row
            sid = k[0]
            version = metadata["versions"][sid]
            assert row["period_id"] == month and row["origin"] == "REAL"
            assert all(row[field] == expected for field, expected in version.items())
            assert row["actual_available_at"] is row["actual_published_at"] is None
            state = row["value_status"]
            latest = to_time(row["latest_input_available_at"])
            signal = to_time(row["signal_available_at"])
            counts[sid]["prior_" + state.lower()] += 1
            if row["reason"] is not None:
                reasons[sid][row["reason"]] += 1
            if latest is not None and latest > cutoff:
                counts[sid]["old_dependency_after_current_cutoff"] += 1
                if latest == cutoff + timedelta(seconds=1):
                    counts[sid]["old_dependency_exactly_one_second_after"] += 1
            if signal > cutoff:
                counts[sid]["old_signal_after_current_cutoff"] += 1
            if state == "FINITE":
                assert Decimal(row["raw_value"]).is_finite()
            else:
                assert state in {"HELD", "SOURCE_NULL"} and row["raw_value"] is None
            if k in samples:
                sample = samples[k]
                for field in ("value_status", "reason", "latest_input_available_at", "signal_available_at"):
                    assert row[field] == sample[field]
                counts[sid]["prior_independent_" + state.lower()] += 1
                if state == "FINITE" and latest is not None and latest <= cutoff and signal <= cutoff:
                    counts[sid]["independent_finite_at_current_clock"] += 1
        for sid in defs:
            missing = sum(k[0] == sid for k in wanted - observed.keys())
            counts[sid]["target"] = len(targets)
            counts[sid]["absent_from_old_axis"] = missing
            totals[sid].update(counts[sid])
        months[month] = {"roster_sha256": roster_digest, "cutoff": cutoff.isoformat(),
                         "states": counts, "prior_rows": docs[f"{month}.rows.json.gz"],
                         "prior_independent": record["comparison"]}
    assert len(months) == 60 and all(totals[sid]["target"] == 24000 for sid in defs)
    receipt = {
        "status": "CURRENT_TARGET_SCOPE_PRIOR_EVIDENCE_AUDIT",
        "prior_root": str(final), "prior_root_sha256": hash_file(final),
        "prior_reference_pool_full": metadata["full_reference_pool_confirmed"],
        "new_values_adopted": 0, "formula_calls": 0,
        "totals": totals, "old_reasons": reasons, "months": months,
    }
    with NamedTemporaryFile(mode="w", dir=OUT.parent, delete=False, encoding="utf-8") as stream:
        json.dump(receipt, stream, ensure_ascii=False, indent=2)
    Path(stream.name).replace(OUT)
    print(json.dumps(totals, ensure_ascii=False))


if __name__ == "__main__":
    run()
