"""Read archived daily outputs for the documented security-session exceptions."""
import csv
import gzip
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

from candle53_cohort import ROOT, daily_price_roster

HANDOFF = ROOT / "handoff"
RUNS = ROOT / "runs"
SOURCE = RUNS / "price3-missing-session-audit-v1"
PRICE3_OVERLAY = RUNS / "price3-first-valid-segment-backfill-v1"


def read(path):
    return json.loads(path.read_text())


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def csv_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def row_key(row):
    return (row["security_id"], row.get("period_id") or row["session_date"],
            row["source_id"], row["component_id"])


def unique_overlay(path, field):
    values = read(path)[field]
    return {row_key(row): row for row in values}


def main():
    missing = csv_rows(SOURCE / "1198_session_classification.csv")
    old_flags = csv_rows(SOURCE / "related_existing_venue_flags.csv")
    evidence = read(SOURCE / "security_evidence_with_public_links.json")
    public = {f"SHARADAR:{item['permaticker']}": item["audit_result"]
              for item in evidence["per_security"].values()}
    targets = {(row["security_id"], row["session_date"]): {
        "kind": "NO_NASDAQ_BAR_FOUND", "evidence": row["classification"],
        "source": row["public_evidence_url"],
    } for row in missing}
    for sid, day in {row_key(row)[:2] for row in old_flags}:
        item = public[sid]
        assert item["first_public_out_of_scope_session"] <= day
        assert (sid, day) not in targets
        targets[sid, day] = {
            "kind": "BAR_WITH_WRONG_OR_UNPROVEN_VENUE",
            "evidence": item["classification"], "source": item["public_evidence"],
        }
    assert len(targets) == 1202

    registry = read(HANDOFF / "527全量组件与复用索引.json")["components_and_reuse_axes"]
    dynamic_ids = {f"FORMULAIC101:{number:03d}" for number in (6, 23, 26, 35, 53, 54)}
    factors = {(row["source_id"], row["component"]): row["family"] for row in registry
               if row["family"] == "PRICE265" or row["source_id"] in dynamic_ids}
    assert len(factors) == 322

    by_month = defaultdict(set)
    for sid, day in targets:
        by_month[day[:7].replace("-", "")].add((sid, day))
    offsets = {month: {f"SHARADAR:{sid}": offset
                       for offset, sid in enumerate(daily_price_roster(month)[0])}
               for month in by_month}
    for month, keys in by_month.items():
        assert all(sid in offsets[month] for sid, _ in keys), month

    manifests = [
        ("61项蜡烛图Section明细对账.json", "receipt_sha256"),
        ("日频修订六项Section对账.json", "receipts"),
        ("日频43项表达式Section对账.json", "receipts"),
        ("日频35项技术窗口Section对账.json", "receipts"),
        ("runs/price74-prefix-progress.json", "completed"),
        ("runs/dynamic6-daily-progress.json", "completed"),
    ]
    selected = []
    for filename, field in manifests:
        loc = ROOT / filename if filename.startswith("runs/") else HANDOFF / filename
        for folder, expected_hash in read(loc)[field].items():
            if folder.startswith("price74-timeline-"):
                sid = f"SHARADAR:{folder.rsplit('-', 1)[1]}"
                keys = {key for key in targets if key[0] == sid}
            else:
                match = re.search(r"-(\d{6})-offset(\d+)-n(\d+)(?:-month)?$", folder)
                if not match:
                    continue
                month, start, size = match.groups()
                start, size = int(start), int(size)
                if month not in by_month or (folder.startswith("candle") and not folder.endswith("-month")):
                    continue
                keys = {key for key in by_month[month] if start <= offsets[month][key[0]] < start + size}
            if keys:
                selected.append((RUNS / folder / "raw.jsonl.gz", keys, expected_hash))
    old_folders = {Path(row["existing_output"]).parents[1].name for row in old_flags}
    old_folders.update(read(HANDOFF / "四项日频400股诊断总对账.json")["run_directories"])
    old_folders.update({"price8-closed-pilot-202501", "price3-fixed-seed-pilot-202101"})
    for folder in sorted(old_folders):
        for month, keys in sorted(by_month.items()):
            for receipt in sorted((RUNS / folder).glob(f"{month[:4]}-{month[4:]}-*/receipt.json")):
                covered = {f"SHARADAR:{sid}" for sid in read(receipt)["scope"]["ids"]}
                batch_keys = {key for key in keys if key[0] in covered}
                if batch_keys:
                    selected.append((receipt.with_name("raw.csv"), batch_keys, None))

    binary = {}
    for filename, field in [
        ("蜡烛图浮点边界复核.json", "proved"),
        ("日频43项表达式024阈值复核.json", "proved_binary64_boundary"),
        ("日频修订六项斜率边界复核.json", "proved_binary64_boundary"),
    ]:
        binary.update(unique_overlay(HANDOFF / filename, field))
    overlay_path = PRICE3_OVERLAY / "overlay.csv.gz"
    assert read(PRICE3_OVERLAY / "receipt.json")["overlay_sha256"] == digest(overlay_path)
    with gzip.open(overlay_path, "rt", newline="") as stream:
        price3 = {row_key(row): row for row in csv.DictReader(stream)
                  if (row["security_id"], row["session_date"]) in targets}

    rows = {}
    pins = {}
    for raw, target_keys, expected_hash in selected:
        receipt = raw.with_name("receipt.json")
        receipt_hash = digest(receipt)
        if expected_hash is not None:
            assert receipt_hash == expected_hash, receipt
        meta = read(receipt)
        is_csv = raw.suffix == ".csv"
        raw_hash = (meta["outputs"][raw.name] if is_csv else meta["raw_sha256"])
        assert digest(raw) == raw_hash, raw
        path = str(raw.relative_to(ROOT))
        pins[path] = {"raw_sha256": raw_hash, "receipt_sha256": receipt_hash}
        ids = re.compile(b"|".join(re.escape(sid.encode() + b'"' if not is_csv
                                             else sid.encode() + b',')
                                    for sid in sorted({sid for sid, _ in target_keys})))
        dates = re.compile(b"|".join(day.encode() for day in sorted({day for _, day in target_keys})))
        opener = raw.open("rb") if is_csv else gzip.open(raw, "rb")
        with opener as stream:
            fields = next(csv.reader([next(stream).decode()])) if is_csv else None
            for line in stream:
                if not ids.search(line) or not dates.search(line):
                    continue
                row = (dict(zip(fields, next(csv.reader([line.decode()]))))
                       if is_csv else json.loads(line))
                key = row_key(row)
                if key[:2] not in target_keys:
                    continue
                if raw.parent.parent.name in {"price8-closed-202101-2512", "price8-closed-pilot-202501"} and key[2] in {
                    "TALIB::ROCP", "TALIB::ROCR", "TALIB::ROCR100",
                }:
                    continue
                assert key not in rows, (key, path)
                assert key[2:] in factors, (key, path)
                state = row.get("state") or row["status"]
                if key in binary:
                    assert state != "FINITE", key
                    state = "FINITE"
                if state != "FINITE" and key in price3 and price3[key]["status"] == "FINITE":
                    state = "FINITE"
                rows[key] = (state, path, row["signal_available_at"])

    expected = {pair + factor for pair in targets for factor in factors}
    assert rows.keys() == expected, (len(rows), len(expected), sorted(expected - rows.keys())[:12])
    assert {row_key(row) for row in old_flags} <= {key for key, val in rows.items() if val[0] == "FINITE"}
    summary = defaultdict(Counter)
    ledger = HANDOFF / "日频场所逐键对账.jsonl.gz"
    with gzip.open(ledger.with_suffix(".tmp"), "wt", encoding="utf-8") as stream:
        for key, (state, path, cutoff) in sorted(rows.items()):
            sid, day, source_id, component = key
            family = factors[key[2:]]
            kind = targets[key[:2]]["kind"]
            final = "HELD_NASDAQ_VENUE" if state == "FINITE" else state
            summary[family][f"{kind}:{final}"] += 1
            stream.write(json.dumps({
                "security_id": sid, "period_id": day, "source_id": source_id,
                "component_id": component, "family": family, "before": state,
                "after": final, "raw_artifact": path, "modeled_cutoff": cutoff,
                **targets[key[:2]],
            }, ensure_ascii=False) + "\n")
    ledger.with_suffix(".tmp").replace(ledger)
    payload = {
        "security_sessions": len(targets), "keys": len(rows), "states": summary,
        "no_quote_audit_receipt_sha256": digest(SOURCE / "receipt.json"),
        "sources": {path.name: digest(path) for path in [
            SOURCE / "1198_session_classification.csv", SOURCE / "related_existing_venue_flags.csv",
            SOURCE / "security_evidence_with_public_links.json"]},
        "original_flagged_rows": len(old_flags),
        "original_flagged_unique_keys": len({row_key(row) for row in old_flags}),
        "newly_held_finite": {family: sum(count for key, count in states.items()
                                         if key.endswith(":HELD_NASDAQ_VENUE"))
                              for family, states in summary.items()},
        "ledger": str(ledger.relative_to(ROOT)), "ledger_sha256": digest(ledger),
        "archive_pins": pins, "eligible_nasdaq_replacements": 0,
    }
    result = HANDOFF / "日频场所统一对账.json"
    result.with_suffix(".tmp").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    result.with_suffix(".tmp").replace(result)
    print(json.dumps({k: v for k, v in payload.items() if k != "archive_pins"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
