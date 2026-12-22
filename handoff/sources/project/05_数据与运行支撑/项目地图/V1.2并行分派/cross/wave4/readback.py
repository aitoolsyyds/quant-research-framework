"""Independently verify the two case-specific open-to-open labels and recorded hashes."""

from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
overlays = json.loads((HERE / "spac_label_overlays.json").read_bytes())
exact_expected = {
    "SHARADAR:110593": ("SSPK", "MAPS", "16.47", "17.8", Fraction(133, 1647)),
    "SHARADAR:631777": ("ARYA", "NAUT", "10.5", "10.09", Fraction(-41, 1050)),
}
assert len(overlays["label_overlays"]) == 2 and overlays["formal_label_files_written"] == 0
for row in overlays["label_overlays"]:
    old, new, first, last, exact = exact_expected[row["security_id"]]
    entry, exit_at = row["endpoints"]
    assert (entry["historical_ticker"], exit_at["historical_ticker"]) == (old, new)
    assert (Decimal(entry["inferred_nominal_open_usd_per_2021_share"]),
            Decimal(exit_at["inferred_nominal_open_usd_per_2021_share"])) == (Decimal(first), Decimal(last))
    # Different form from the wealth/initial-wealth check used to generate the overlay.
    assert (Fraction(last) - Fraction(first)) / Fraction(first) == exact == Fraction(row["gross_forward_return_exact"])
    assert abs(Fraction(row["gross_forward_return"]) - exact) < Fraction("1e-33")
    assert row["original_label_return"] is None and row["observed_fill"] is False
assert overlays["original_spac_gap_count"] == 39
assert len(overlays["remaining"]) == overlays["remaining_spac_gap_count_excluding_prior_and_new"] == 36
assert all(item["label_return"] is None for item in overlays["remaining"])

refs = overlays["inputs"] + [row["official_market_notice"] for row in overlays["label_overlays"]]
for ref in refs:
    blob = Path(ref["path"]).read_bytes()
    assert len(blob) == ref["bytes"] and sha256(blob).hexdigest() == ref["sha256"]
print(json.dumps({"labels_checked": 2, "remaining_spac_null_labels_checked": 36,
                  "frozen_and_public_file_refs_checked": len(refs), "differences": 0}))
