"""Attach explicit warm-up evidence to first-wave VolumeTrend nulls."""

from collections import defaultdict
from datetime import date
import gzip
import json
import math
from pathlib import Path
from tempfile import NamedTemporaryFile

from candle53_cohort import typed_quotes
from monthly_market7_cohort import ROOT, bind, pilot_inputs, sha, yearscope


def run():
    report = json.loads((ROOT / "handoff/月频市场七项归档总对账.json").read_bytes())
    targets = defaultdict(dict)
    for receipt in report["receipts"]:
        path = ROOT / receipt
        raw = path.with_name("rows.jsonl.gz")
        assert sha(path) == report["receipts"][receipt]
        assert sha(raw) == json.loads(path.read_bytes())["raw_sha256"]
        with gzip.open(raw, "rt") as stream:
            for row in map(json.loads, stream):
                if (row["source_id"] == "OSAP:2026.10:VolumeTrend" and row["state"] == "SOURCE_NULL"
                        and not row.get("independent_inputs_summary")):
                    targets[row["period_id"]][row["native_security_id"]] = str(raw.relative_to(ROOT))

    manifest = pilot_inputs.store_manifest()
    _, oracle, _, _ = bind()
    result = []
    for period, ids in sorted(targets.items()):
        _, ends, cutoffs, calendar = yearscope(int(period[:4]))
        endpoint, cutoff = ends[period], cutoffs[period]
        first = date(endpoint.year - 5, endpoint.month, 1)
        delivery = pilot_inputs.delivery_index(sorted(calendar), calendar)
        observed = {native: defaultdict(list) for native in ids}
        quotes = typed_quotes(ids, first, endpoint, manifest, ("volume",))
        for (native, day), quote in quotes.items():
            if day not in calendar:
                continue
            assert quote["bar_close_at"] == calendar[day][1] and quote["available_at"] == delivery[day]
            volume = quote["volume"]
            valid = (volume is not None and math.isfinite(volume) and volume >= 0
                     and not quote["field_issue_mask"] & oracle.MASK["volume"] and quote["available_at"] <= cutoff)
            observed[native][day.strftime("%Y-%m")].append(valid)
        for native, months in observed.items():
            # The rolling mean requires 30 valid calendar months in the latest 60.
            usable = sorted(month for month, days in months.items() if all(days) and month > first.isoformat()[:7])
            assert len(usable) < 30
            result.append({"period": period, "security_id": f"SHARADAR:{native}",
                           "valid_mean_months": len(usable), "minimum": 30,
                           "reason": "INSUFFICIENT_MONTHS", "archive": ids[native]})
    assert len(result) == sum(len(ids) for ids in targets.values()) and result
    out = ROOT / "handoff/月频成交量趋势早期留空核验.json"
    contents = {"snapshot_id": manifest["snapshot_id"], "source_id": "OSAP:2026.10:VolumeTrend", "rows": result}
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=out.parent, delete=False) as stream:
        json.dump(contents, stream, ensure_ascii=False, indent=2)
    Path(stream.name).replace(out)
    assert json.loads(out.read_bytes()) == contents
    print({"verified_rule_nulls": len(result), "most_valid_months": max(r["valid_mean_months"] for r in result)})


if __name__ == "__main__":
    run()
