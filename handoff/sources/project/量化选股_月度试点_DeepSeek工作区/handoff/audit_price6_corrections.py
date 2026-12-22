"""Read back corrected or expression daily indicators without recalculating values."""

import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster
from candle_full_dispatch import atomic_json
from price43_finite_cohort import KINDS
from price6_corrections_cohort import SOURCES
from quant_pilot.pilot_inputs import calendar, delivery_index


def key(row):
    return row["period_id"], row["security_id"], row["source_id"], row["component_id"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--expressions", action="store_true")
    mode.add_argument("--technical", action="store_true")
    args = parser.parse_args()
    handoff = ROOT / "handoff"
    runs = ROOT / "runs"
    scope = handoff / "余下158项日频范围与种子.json"
    scope_sha = hash_file(scope)
    plan = json.loads(scope.read_bytes())
    report = handoff / "日频修订六项斜率边界复核.json"
    if args.technical:
        versions = {sid: r for sid, r in plan["sources"].items() if r.get("kernel_kind") == "technical_bulk"}
        assert len(versions) == 35
        route, folder_prefix, artifact, initial = "price35-finite-technical", "price35-finite-technical", "日频35项技术窗口", 2
        overlay, adjudication_sha = [], None
    elif args.expressions:
        versions = {sid: r for sid, r in plan["sources"].items()
                    if r.get("kernel_kind") in KINDS and r["route"] == "EXISTING_NATIVE"}
        assert len(versions) == 43
        route, folder_prefix, artifact, initial = "price43-expressions", "price43-expressions", "日频43项表达式", 2
        report = handoff / "日频43项表达式024阈值复核.json"
        overlay = json.loads(report.read_bytes())["proved_binary64_boundary"]
        adjudication_sha = hash_file(report)
    else:
        versions = {sid: plan["sources"][sid] for sid in SOURCES}
        route, folder_prefix, artifact, initial = "price6-corrections", "price6-current-corrections", "日频修订六项", 8
        overlay = json.loads(report.read_bytes())["proved_binary64_boundary"]
        adjudication_sha = hash_file(report)
    progress = json.loads((runs / f"{route}-progress.json").read_bytes())
    components = {sid: len(spec["components"]) for sid, spec in versions.items()}
    if args.technical:
        assist_file = runs / f"{route}-older-progress.json"
        if assist_file.exists():
            assist = json.loads(assist_file.read_bytes())["completed"]
            assert all(progress["completed"].get(name, digest) == digest for name, digest in assist.items())
            progress["completed"].update(assist)
    component_count = sum(components.values())
    target = 502000 * component_count
    assert progress["target_keys"] == target
    proofs = {key(row): row for row in overlay}
    assert len(proofs) == len(overlay)
    cal = calendar()
    available = delivery_index(sorted(cal), cal)
    states, by_source = Counter(), {sid: Counter() for sid in versions}
    receipts, missing = {}, []
    applied = 0
    pending_path = handoff / f"{artifact}待核.jsonl.gz"
    with NamedTemporaryFile(dir=handoff, delete=False) as tmp:
        staged = Path(tmp.name)
    try:
        with gzip.open(staged, "wt", encoding="utf-8", compresslevel=3) as pending:
            for period, window in plan["months"].items():
                ids, roster, _, _ = daily_price_roster(period)
                assert roster == window["roster_sha256"]
                dates = {d.isoformat(): t.isoformat() for d, t in available.items() if d.strftime("%Y%m") == period}
                assert len(dates) == window["sessions"]
                shards = [(0, initial), (initial, 50 - initial)] if period == "202501" else [(0, 50)]
                shards.extend((offset, 50) for offset in range(50, 400, 50))
                for offset, n in shards:
                    name = f"{folder_prefix}-{period}-offset{offset}-n{n}"
                    expected = n * len(dates) * component_count
                    if name not in progress["completed"]:
                        missing.append({"period": period, "offset": offset, "securities": n, "expected_keys": expected})
                        states["UNCOMMITTED"] += expected
                        for sid, states_for_source in by_source.items():
                            states_for_source["UNCOMMITTED"] += n * len(dates) * components[sid]
                        continue
                    path = runs / name / "receipt.json"
                    checksum = hash_file(path)
                    assert progress["completed"][name] == checksum
                    rec = json.loads(path.read_bytes())
                    raw = path.with_name("raw.jsonl.gz")
                    assert rec["raw_sha256"] == hash_file(raw) and rec["roster_sha256"] == roster
                    assert rec["scope_sha256"] == scope_sha and rec["period"] == period
                    assert rec["offset"] == offset and rec["securities"] == n and rec["keys"] == expected
                    assert rec["actual_historical_publication_verified"] is False
                    wanted = {f"SHARADAR:{i}" for i in ids[offset:offset + n]}
                    seen, original = set(), Counter()
                    with gzip.open(raw, "rt", encoding="utf-8") as stream:
                        for row in map(json.loads, stream):
                            identity = key(row)
                            day, native, sid, component = identity
                            assert native in wanted and row["signal_available_at"] == dates[day]
                            assert component in versions[sid]["components"] and identity not in seen
                            assert row["project_version"] == versions[sid]["definition_version"]
                            seen.add(identity)
                            state, value = row["state"], row["raw"]
                            assert state in {"FINITE", "SOURCE_NULL", "HELD", "HELD_INDEPENDENT_DISAGREEMENT"}
                            assert (value is not None) == (state == "FINITE")
                            assert value is None or math.isfinite(value)
                            original[state] += 1
                            if state == "HELD_INDEPENDENT_DISAGREEMENT" and identity in proofs:
                                proof = proofs.pop(identity)
                                assert proof["receipt_sha256"] == checksum and proof["receipt"] == str(path.relative_to(ROOT))
                                assert proof["observed"] == row["observed"] and proof["independent"] == row["independent"]
                                assert proof["state"] == "FINITE" and row["observed"] == ["FINITE", proof["raw"]]
                                state = "FINITE"
                                applied += 1
                            if state in {"HELD", "HELD_INDEPENDENT_DISAGREEMENT"}:
                                row["receipt"] = str(path.relative_to(ROOT))
                                pending.write(json.dumps(row, ensure_ascii=False) + "\n")
                            states[state] += 1
                            by_source[sid][state] += 1
                    assert len(seen) == expected and original == rec["states"]
                    receipts[name] = checksum
        assert not proofs and states.total() == target
        assert all(c.total() == 502000 * components[sid] for sid, c in by_source.items())
        staged.replace(pending_path)
    finally:
        staged.unlink(missing_ok=True)
    result = {"target_keys": target, "states": dict(states), "by_source": by_source,
              "committed_shards": len(receipts), "receipts": receipts, "uncommitted_shards": missing,
              "adjudicated_keys": applied, "adjudication_sha256": adjudication_sha,
              "pending_path": str(pending_path.relative_to(ROOT)), "pending_sha256": hash_file(pending_path),
              "actual_historical_publication_verified": False}
    out = handoff / f"{artifact}Section对账.json"
    atomic_json(out, result)
    assert json.loads(out.read_bytes()) == result
    print({k: result[k] for k in ("target_keys", "states", "committed_shards", "adjudicated_keys")}, flush=True)
    return int(bool(missing) or bool(states["HELD_INDEPENDENT_DISAGREEMENT"]))


if __name__ == "__main__":
    raise SystemExit(main())
