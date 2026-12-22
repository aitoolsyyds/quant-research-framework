"""Index the seven remaining monthly price indicators without rerunning old values."""

import argparse
from collections import Counter, defaultdict
from datetime import timedelta
import gzip
import json
import struct
from tempfile import TemporaryDirectory
from pathlib import Path

from audit_monthly_legacy import HIGH52, HIGH52_METADATA, HIGH52_METADATA_SHA256, MARKET7, clock, high52_proved_registration
from calculation527.catalog import registry
from monthly_jkp_first import ROOT, sha
from monthly_nominal_cohort import legacy_rows, yearscope


def archive_folder(year):
    return ROOT / "runs" / f"monthly-market7-prior-v2-{year}"


def run(year):
    out = archive_folder(year)
    if out.exists():
        prior = json.loads((out / "receipt.json").read_text())
        assert prior["candidate_sha256"] == sha(out / "candidates.jsonl.gz")
        return prior
    rosters, ends, cutoffs, _ = yearscope(year)
    versions = {sid: row["current_version"] for sid, row in registry() if sid in MARKET7}
    unsigned, previous, proof, old_axis_sha = legacy_rows(year, rosters, cutoffs, group="MARKET7")
    counts = defaultdict(Counter)
    with TemporaryDirectory(dir=out.parent) as scratch:
        stage = Path(scratch) / "result"
        stage.mkdir()
        raw = stage / "candidates.jsonl.gz"
        with gzip.open(raw, "wt", encoding="utf-8") as stream:
            for period, (ids, _) in rosters.items():
                cutoff, end = cutoffs[period], ends[period].isoformat()
                for native in ids:
                    bucket = native % 64
                    for sid in MARKET7:
                        counts[sid]["target"] += 1
                        row = previous.get((int(period), native, sid))
                        reason = ("UNSIGNED_BUCKET" if bucket in unsigned else "NO_CURRENT_OLD_KEY" if bucket in proof
                                  else "OLD_RECEIPT_UNBOUND")
                        original_raw = original_state = original_version = input_at = signal = None
                        sampled = False
                        if row is not None:
                            description, cause, timing, bits, sampled = row
                            original_version = description["project_version"]
                            if original_version != versions[sid]:
                                assert sid == HIGH52 and high52_proved_registration(description)
                                counts[sid]["same_kernel_formal_registration_label"] += 1
                            input_at, signal = timing["latest_input_available_at"], timing["signal_available_at"]
                            original_state = cause["status"]
                            reason = "MATCHED_PRIOR_CLOCK_AND_ENDPOINT"
                            if (clock(signal) != cutoff + timedelta(seconds=1)
                                    or timing["observation_endpoint"] != end
                                    or timing["actual_available_at"] is not None
                                    or timing["actual_published_at"] is not None
                                    or (input_at and clock(input_at) > cutoff)
                                    or (original_state == "FINITE" and not input_at)):
                                reason = "OLD_CLOCK_OR_ENDPOINT_UNBOUND"
                            original_raw = struct.unpack(">d", bits.to_bytes(8, "big"))[0] if bits is not None else None
                            assert (original_raw is not None) == (original_state == "FINITE")
                            counts[sid]["old_" + original_state.lower()] += 1
                            if sampled:
                                counts[sid]["old_independent_" + original_state.lower()] += 1
                        counts[sid][reason] += 1
                        if row is not None and original_state == "FINITE" and reason == "MATCHED_PRIOR_CLOCK_AND_ENDPOINT":
                            counts[sid]["finite_current_archive_candidates"] += 1
                            if sampled:
                                counts[sid]["finite_independent_current_archive_candidates"] += 1
                        item = {"period_id": period, "native_security_id": native, "source_id": sid,
                                "component_id": "raw", "project_version": versions[sid], "audit": reason,
                                "archive_cutoff": cutoff.isoformat(), "observation_endpoint": end,
                                "old_raw": original_raw, "old_status": original_state, "old_project_version": original_version,
                                "old_input_at": input_at, "old_signal_at": signal, "old_independent_sample": sampled}
                        stream.write(json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n")
        expected = len(rosters) * 400 * len(MARKET7)
        assert expected == sum(row["target"] for row in counts.values())
        receipt = {"year": year, "expected_keys": expected, "audit_counts": counts, "old_axis_sha256": old_axis_sha,
                   "roster_sha256": {period: digest for period, (_, digest) in rosters.items()},
                   "old_proof": proof, "candidate_sha256": sha(raw), "formula_calls": 0, "adopted_keys": 0,
                   "high52_version_binding": {"path": str(HIGH52_METADATA), "sha256": HIGH52_METADATA_SHA256},
                   "actual_historical_publication_verified": False}
        (stage / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        stage.rename(out)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", required=True, type=int, choices=range(2021, 2026))
    year = parser.parse_args().year
    result = run(year)
    print(json.dumps({k: result[k] for k in ("year", "expected_keys", "audit_counts", "adopted_keys")}, ensure_ascii=False))
