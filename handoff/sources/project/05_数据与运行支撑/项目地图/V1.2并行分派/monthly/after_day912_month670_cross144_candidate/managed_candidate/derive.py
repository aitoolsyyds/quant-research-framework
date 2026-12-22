"""Rebind the audited day10/month43 supervisor to one original queue successor."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_day911_month669_cross128_candidate/managed_candidate"
PINS = {
    "controller.py": "a0d3a1a793427517bf145f2c7d5c1b26a1a6e32da09db2270be57966067be717",
    "contract.py": "fa196e26f0836c88211299593d4369bd7717e7a4bf2cf186fd5cc0e18afe1847",
    "fiscal_gate.py": "79dcb02a61de4e7e00ab9ef8b5172ff7da09a436e39cd026c265457043cd0334",
    "release.py": "87554c82f8c68f0dd66c12993f6782d9a3417577fe3d57e5762d8c8d2f351732",
    "native.py": "737a25c9a6e6caefc25ad721ca05d1971d6ae956c35fcdda9ff841399abfeeb1",
    "month_adapter.py": "e575396f875515f56c61024ffd925401d3ace7a087d17d013aa4be5479d236f2",
    "prepare_pair.py": "6e04dc13af51596f07f8415fba5c0358442d994229143cb3bf5ecd66abbfcd6d",
    "preflight_candidate.py": "089b990e1befbdba2c83c3b4cdf2225b45dd92775700551d6b42e088cf60e6e6",
    "verify_private.py": "755dabdd4b5eea740fcdd1e54bb705bf04637c24fa97ed01bd097f52b48b9527",
    "verify_private_inode.py": "fdba77bb1e5b84e8cdbadf4a84ca539bcd9ba6e7faf1e6acaeef510b513fb11e",
    "verify_private_parallel.py": "002d2913a3ca659adab1fe9aa74b6a0ea2ad3c89dc875d7ba3d47e12dcac5161",
}
JOB = ("day10-month43-after-cross128-136", "day11-month46-after-cross144-152")
SCOPE_NAME = ("DAY10_MONTH43", "DAY11_MONTH46")
CROSS_TAG = ("CROSS128", "CROSS144")
FISCAL_KEY = ("fiscal144", "fiscal146")
WAVE_HANDOFF = ("wave34_handoff", "wave35_handoff")
EDITS = {
    "controller.py": (JOB, WAVE_HANDOFF, FISCAL_KEY,
        ("RUN_DAILY10_2024_AND_MONTH43_2019_AFTER_FISCAL144_AND_CROSS128_136",
         "RUN_DAILY11_2024_AND_MONTH46_2019_AFTER_FISCAL146_AND_CROSS144_152")),
    "contract.py": (
        ("Frozen Day10/2024 and Month43/2019", "Frozen Day11/2024 and Month46/2019"),
        ("other39-daily6.10.2024", "other39-daily6.11.2024"), ("month61.43.2019", "month61.46.2019"),
        ("fiscal/after_fiscal142_next_frozen_candidate", "fiscal/after_fiscal144_next_frozen_candidate"),
        ("daily6_after_cross128_10_2024", "daily6_after_cross144_11_2024"),
        ("ACTUAL_DAY10_BOARD_002.json", "ACTUAL_DAY11_BOARD_001.json"),
        ("5ace64b9f04266f65a974ee293812c354f376a1fef879409ce27bb2b96317387",
         "b58ca25bb63b998d71325518098e16ff6898a6b930400ed36560e6be40252844"),
        ('"readback-002"', '"readback-001"'), ("(DAY, MONTH, DAY, 206, MONTH)", "(DAY, MONTH, DAY, 207, MONTH)"),
        ("142_911_669", "144_912_670"), SCOPE_NAME, ("MONTH43_", "MONTH46_"),
        ("(61032, 72, 1184)", "(67350, 72, 1409)"), ("(25315, 1464, MONTH", "(35624, 1464, MONTH"),
        ("(1184, 80524855, 100663296)", "(1409, 81605935, 100663296)"),
        ("ORIGINAL_DAILY10_BOARD_OWNER_OR_BUDGET_MISMATCH", "ORIGINAL_DAILY11_BOARD_OWNER_OR_BUDGET_MISMATCH"),
        ("keys=61032, samples=72", "keys=67350, samples=72"), FISCAL_KEY,
    ),
    "fiscal_gate.py": (
        ("Wave34 Fiscal144", "Wave35 Fiscal146"), ("original completed Cross128", "original completed Cross144"),
        ("edb680205205f04058131278a9e79c38ca3be1eec840d17ca4ce5ad90a0108e7",
         "1572ddfe61f32e99e293adf666849dff26655a3a1331ea99d051ead0217cbbe2"),
        ("dfce0ad6e5582290c30d6b57d54571d4b83a23c1729345543cd1835671eec0c1",
         "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"),
        ("day10_month43", "day11_month46"), ("exact_cross128", "exact_cross144"),
        ("(144, 56_659_500)", "(146, 57_716_226)"), ('["202111", "202112"]', '["202201", "202202"]'),
        ("(911, 54_396_804)", "(912, 54_457_836)"), ("(669, 19_252_637)", "(670, 19_277_952)"),
        ("EXACT_144_FISCAL_PROGRESS", "EXACT_146_FISCAL_PROGRESS"), ("142_911_669", "144_912_670"),
        ("EXACT_911_669_AXES", "EXACT_912_670_AXES"), ("FISCAL144", "FISCAL146"), ("FORMAL144", "FORMAL146"),
        CROSS_TAG, ("WAVE34_", "WAVE35_"), WAVE_HANDOFF, FISCAL_KEY, SCOPE_NAME,
    ),
    "release.py": (JOB, ("61032, 72", "67350, 72"), ("25315, 1464", "35624, 1464"), SCOPE_NAME, WAVE_HANDOFF),
    "native.py": (("FROZEN, DAY, 61032, 72", "FROZEN, DAY, 67350, 72"), ("YEAR=2019, BUCKET=43", "YEAR=2019, BUCKET=46")),
    "preflight_candidate.py": (("Day10/Month43", "Day11/Month46"), ("142/911/669", "144/912/670"), SCOPE_NAME,
                                FISCAL_KEY, ('"cross128"', '"cross144"')),
    "verify_private.py": (("private-day10-month43-", "private-day11-month46-"), JOB,
                          ("MONTH43_FROZEN_OWNER_CONTRACT", "MONTH46_FROZEN_OWNER_CONTRACT")),
}


def derive():
    for name, digest in PINS.items():
        path = DONOR / name
        raw = path.read_bytes()
        if path.resolve() != path or sha256(raw).hexdigest() != digest:
            raise ValueError("PINNED_ORIGINAL_SUPERVISOR_SOURCE_CHANGED:" + name)
        text = raw.decode()
        for old, new in EDITS.get(name, ()):
            if old not in text:
                raise ValueError(f"EXACT_PAIR_REBIND_SOURCE_SITE_CHANGED:{name}:{old}")
            text = text.replace(old, new)
        ast.parse(text, filename=name)
        target = HERE / name
        if not target.exists():
            with target.open("x") as handle:
                handle.write(text)
        elif target.read_text() != text:
            raise ValueError("PRESERVE_DIFFERENT_DERIVED_SOURCE:" + name)


if __name__ == "__main__":
    derive()
