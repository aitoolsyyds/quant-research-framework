"""Reconcile FirmAge and FirmAgeMom in the current, independent stock pool."""

from datetime import datetime
import gzip
import json
from tempfile import TemporaryDirectory

from audit_dynamic34_reference import AXES, HANDOFF, INDEX, RUNS, load, monthly_rows, pin
from audit_first_fiscal_reuse import hash_file
from candle_full_dispatch import atomic_json
from cross_reference_audit import GOAL, month_roster
from dynamic_monthly_qualification import MonthlyQualification


def main():
    dynamic_doc = HANDOFF / "动态34项Section总对账.json"
    assert load(dynamic_doc)["coverage_keys"] == 16112000
    definitions = {r["source_id"]: r for r in load(INDEX)["components_and_reuse_axes"] if r["family"] == "AGEFAM2"}
    assert set(definitions) == {"OSAP:2026.10:FirmAge", "OSAP:2026.10:FirmAgeMom"}
    age = RUNS / "firmage-cohort-202101-2512"
    base = load(age / "receipt.json")
    assert base["raw_sha256"] == hash_file(age / "raw.jsonl")
    assert base["counts"]["keys"] == 24000
    targets = {}
    for month in sorted(load(AXES)["months"]):
        ids, digest = month_roster(month)
        receipt = load(RUNS / f"pilot6-{month}-delayed-v1/receipt.json")
        assert digest == receipt["values_sha256"] == base["roster_hashes"][month]
        targets[month] = (set(ids), datetime.fromisoformat(receipt["cutoff"]))
    qualification = MonthlyQualification()
    with TemporaryDirectory(dir=HANDOFF, prefix=".agefam-") as work:
        from pathlib import Path
        raw = Path(work) / "FirmAgeMom逐键状态.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8", compresslevel=3) as stream:
            fam = monthly_rows(stream, "FirmAgeMom", targets, definitions["OSAP:2026.10:FirmAgeMom"]["current_version"],
                               qualification, GOAL / "fam_final_state_execution_v2/ROOT_ACCEPTANCE.json")
        raw.replace(HANDOFF / raw.name)
    out = HANDOFF / "公司年龄与动量Section总对账.json"
    result = {"coverage_keys": 48000, "source_ids": sorted(definitions),
              "FirmAge": {"states": base["counts"]["states"], "reused": base["counts"]["reuse_raw"],
                          "independently_filled": base["counts"]["new_cohort_key"], "receipt": pin(age / "receipt.json"),
                          "artifact": pin(age / "raw.jsonl")},
              "FirmAgeMom": {**fam, "artifact": pin(HANDOFF / raw.name), "qualification_pins": qualification.pins},
              "dynamic34_closeout": pin(dynamic_doc), "actual_historical_publication_verified": False}
    assert sum(sum(result[k]["states"].values()) for k in ("FirmAge", "FirmAgeMom")) == result["coverage_keys"]
    atomic_json(out, result)
    assert load(out) == result
    print({k: result[k]["states"] for k in ("FirmAge", "FirmAgeMom")})


if __name__ == "__main__":
    main()
