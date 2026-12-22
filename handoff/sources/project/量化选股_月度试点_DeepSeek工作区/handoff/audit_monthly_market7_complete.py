"""Independently account for the seven market-month components in the 60 target rosters."""

from collections import Counter, defaultdict
import fcntl
import gzip
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_monthly_legacy import MARKET7
from audit_monthly_market7 import archive_folder
from calculation527.catalog import registry
from monthly_jkp_first import ROOT, sha
from monthly_nominal_cohort import yearscope
from quant_pilot.pilot_inputs import store_manifest


def run():
    out = ROOT / "handoff/月频市场七项归档总对账.json"
    with (ROOT / "runs/.monthly-market7-audit.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return reconcile(out)


def reconcile(out):
    versions = {sid: row["current_version"] for sid, row in registry() if sid in MARKET7}
    scopes = {}
    prior_hashes = {}
    snapshot = store_manifest()["snapshot_id"]
    for year in range(2021, 2026):
        rosters, endpoints, cutoffs, _ = yearscope(year)
        prior_dir = archive_folder(year)
        prior_receipt = json.loads((prior_dir / "receipt.json").read_text())
        prior_hash = sha(prior_dir / "candidates.jsonl.gz")
        assert prior_receipt["year"] == year and prior_receipt["candidate_sha256"] == prior_hash
        assert prior_receipt["roster_sha256"] == {p: entry[1] for p, entry in rosters.items()}
        prior_hashes[year] = prior_hash
        for period, (ids, digest) in rosters.items():
            scopes[period] = (set(ids), digest, endpoints[period].isoformat(), cutoffs[period].isoformat())
    expected = {(p, native, sid) for p, (ids, _, _, _) in scopes.items() for native in ids for sid in versions}
    assert len(expected) == 168000
    seen, missing = set(), Counter()
    matched, methods, issues, held, receipts = Counter(), Counter(), Counter(), Counter(), {}
    by_period = defaultdict(Counter)
    rule_nulls = defaultdict(Counter)
    pending = []
    warmup_path = ROOT / "handoff/月频成交量趋势早期留空核验.json"
    warmup_proof = json.loads(warmup_path.read_bytes())
    volume_trend = "OSAP:2026.10:VolumeTrend"
    assert warmup_proof["source_id"] == volume_trend and warmup_proof["snapshot_id"] == snapshot
    warmup_by_key = {(r["period"], r["security_id"], volume_trend): r for r in warmup_proof["rows"]}
    assert len(warmup_by_key) == len(warmup_proof["rows"])
    for path in sorted((ROOT / "runs").glob("monthly-market7-*-offset*-n*/receipt.json")):
        doc = json.loads(path.read_text())
        raw = path.with_name("rows.jsonl.gz")
        assert doc["raw_sha256"] == sha(raw) and not doc["actual_historical_publication_verified"]
        for filename, digest in doc["frozen_inputs"].items():
            assert sha(Path(filename)) == digest
        period = doc["period"]
        _, roster, endpoint, cutoff = scopes[period]
        assert doc["roster_sha256"] == roster
        assert doc["prior_sha256"] == prior_hashes[int(period[:4])]
        assert doc["typed_input"]["snapshot_id"] == snapshot
        counts, invocation = Counter(), Counter()
        with gzip.open(raw, "rt", encoding="utf-8") as source:
            for row in map(json.loads, source):
                sid = row["source_id"]
                key = row["period_id"], row["native_security_id"], sid
                assert key in expected and key not in seen and key[0] == period
                assert row["component_id"] == "raw" and row["project_version"] == versions[sid]
                assert (row["observation_endpoint"], row["archive_cutoff"]) == (endpoint, cutoff)
                actual, state, method = row["raw"], row["state"], row["method"]
                assert (actual is not None) == (state == "FINITE")
                assert actual is None or math.isfinite(actual)
                seen.add(key)
                counts[state] += 1
                invocation[method] += 1
                by_period[period][state] += 1
                if method == "UNRESOLVED" or state == "HELD":
                    pending.append({"key": key, "state": state,
                                    "evidence": str(raw.relative_to(ROOT)),
                                    "independent_reason": row["independent_reason"],
                                    "follow_up": ("DIAGNOSE_VALUE_OR_STATE_DIFFERENCE" if method == "UNRESOLVED"
                                                  else "RESOLVE_TYPED_INPUT_OR_TIMING")})
                if method == "UNRESOLVED":
                    issues[sid] += 1
                else:
                    assert state in {"FINITE", "SOURCE_NULL", "HELD"}
                    matched[state] += 1
                    if state == "HELD":
                        held[sid] += 1
                    if state == "SOURCE_NULL":
                        detail = row.get("independent_inputs_summary", {})
                        reason = row.get("native_reason") or row["independent_reason"]
                        if sid == volume_trend and not detail:
                            proof = warmup_by_key.pop((period, f"SHARADAR:{key[1]}", sid))
                            assert proof["archive"] == str(raw.relative_to(ROOT))
                            assert proof["valid_mean_months"] < proof["minimum"] == 30
                            reason = proof["reason"]
                        if sid == volume_trend and detail and (
                            len(detail["fit_months"]) < 30 or len(detail["mean_months"]) < 30
                        ):
                            reason = "INSUFFICIENT_MONTHS"
                        rule_nulls[sid][reason] += 1
        assert counts == doc["states"] and invocation == doc["methods"]
        assert counts.total() == doc["expected_keys"] and counts.total() - invocation["UNRESOLVED"] == doc["matched_keys"]
        methods.update(invocation)
        receipts[str(path.relative_to(ROOT))] = sha(path)
    for period, _, sid in expected - seen:
        missing[sid] += 1
        by_period[period]["NO_COMMITTED_ROW"] += 1
    verified = matched["FINITE"] + matched["SOURCE_NULL"]
    result = {"target_keys": len(expected), "covered_keys": len(seen), "verified_keys": verified,
              "matched_keys": matched.total(), "states": matched, "methods": methods,
              "rule_null_by_source_and_reason": dict(rule_nulls),
              "legacy_volume_warmup_evidence": {"path": str(warmup_path.relative_to(ROOT)),
                                                "sha256": sha(warmup_path)},
              "unverified_missing_by_source": missing, "unverified_held_by_source": held,
              "unverified_disagreement_by_source": issues, "receipts": receipts,
              "periods": dict(sorted(by_period.items())), "pending_committed_keys": pending,
              "input_snapshot_id": snapshot, "prior_candidate_sha256_by_year": prior_hashes,
              "actual_historical_publication_verified": False}
    assert len(expected) - verified == missing.total() + issues.total() + held.total()
    assert len(pending) == issues.total() + held.total()
    assert not warmup_by_key
    assert sum(reasons.total() for reasons in rule_nulls.values()) == matched["SOURCE_NULL"]
    assert all(count.total() == 2800 for count in by_period.values()) and len(by_period) == 60
    with NamedTemporaryFile(mode="w", dir=out.parent, encoding="utf-8", delete=False) as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
    Path(file.name).replace(out)
    print(json.dumps({k: v for k, v in result.items() if k not in {"receipts", "periods", "pending_committed_keys"}},
                     ensure_ascii=False))
    return int(missing.total() + issues.total() + held.total() > 0)


if __name__ == "__main__":
    raise SystemExit(run())
