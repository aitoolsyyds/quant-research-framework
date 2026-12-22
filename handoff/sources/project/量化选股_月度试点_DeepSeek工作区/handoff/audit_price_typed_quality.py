"""Identify typed quality or archive-clock gates omitted from earlier price grids."""

from collections import Counter, defaultdict
from datetime import date
import gzip
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import daily_price_roster, typed_quotes
from quant_pilot import pilot_inputs
from quant_pilot.price265_workspace import FIELDS, MASK


def run():
    out = ROOT / "runs/price-typed-quality-census-2018-2025"
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert hash_file(out / "findings.jsonl.gz") == receipt["findings_sha256"]
        return receipt
    target, latest, rosters = {}, {}, {}
    members = defaultdict(set)
    for y in range(2021, 2026):
        for m in range(1, 13):
            period = f"{y:04d}{m:02d}"
            ids, digest, prior, _ = daily_price_roster(period)
            rosters[period] = {"prior_roster": prior, "digest": digest}
            target[period] = set(ids)
            latest.update({native: period for native in ids})
    manifest = pilot_inputs.store_manifest()
    source_file = Path(manifest["source"]["path"])
    source_stat = source_file.stat()
    assert (source_stat.st_size, source_stat.st_mtime_ns) == (manifest["source"]["bytes"], manifest["source"]["mtime_ns"])
    for native in latest:
        members[native % manifest["bucket_count"]].add(native)
    archive = pilot_inputs.calendar()
    ready = pilot_inputs.delivery_index(sorted(archive), archive)
    start, end = date(2018, 1, 2), date(2025, 12, 31)
    counts, target_flags, warm_flags = Counter(), Counter(), Counter()
    with TemporaryDirectory(dir=out.parent) as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        findings = stage / "findings.jsonl.gz"
        with gzip.open(findings, "wt", encoding="utf-8") as sink:
            for bucket, ids in sorted(members.items()):
                rows = typed_quotes(sorted(ids), start, end, manifest, FIELDS)
                for (native, session), row in rows.items():
                    month = session.strftime("%Y%m")
                    if month > latest[native]:
                        continue
                    if session not in ready:
                        counts["non_exchange_session_observations"] += 1
                        continue
                    counts["typed_rows_in_dependency_envelope"] += 1
                    current = native in target.get(month, ())
                    if current:
                        counts["typed_rows_on_output_grid"] += 1
                    if row["bar_close_at"] != archive[session][1] or row["available_at"] != ready[session]:
                        counts["archive_clock_differences"] += 1
                        sink.write(json.dumps({"native": native, "day": session.isoformat(),
                                               "issue": "ARCHIVE_CLOCK_DIFFERENCE", "target_day": current}) + "\n")
                    mask = row["field_issue_mask"]
                    assert type(mask) is int and row["source_row_id"] >= 0
                    extra = []
                    for field in FIELDS:
                        value = row[field]
                        numeric = (value is not None and math.isfinite(value)
                                   and (value >= 0 if field == "volume" else value > 0))
                        if numeric and mask & MASK[field]:
                            extra.append(field)
                    if extra:
                        (target_flags if current else warm_flags).update(extra)
                        sink.write(json.dumps({"native": native, "day": session.isoformat(),
                                               "issue": "NUMERIC_WITH_TYPED_MASK_REJECT", "target_day": current,
                                               "source_row_id": row["source_row_id"], "mask": mask, "fields": extra}) + "\n")
                counts["source_buckets_checked"] += 1
        final_stat = source_file.stat()
        assert (source_stat.st_size, source_stat.st_mtime_ns) == (final_stat.st_size, final_stat.st_mtime_ns)
        receipt = {
            "status": "READ_ONLY_TYPED_QUALITY_AND_MODEL_CLOCK_CENSUS",
            "snapshot": manifest["snapshot_id"], "from": start.isoformat(), "to": end.isoformat(),
            "target_securities": len(latest), "target_rosters": rosters, "counts": counts,
            "extra_mask_rejections_on_output_grid": target_flags, "extra_mask_rejections_other_prefix_rows": warm_flags,
            "findings_sha256": hash_file(findings), "formulas_rerun": 0, "actual_historical_publication_verified": False,
        }
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    receipt = run()
    print(json.dumps({key: value for key, value in receipt.items() if key != "target_rosters"},
                     ensure_ascii=False))
