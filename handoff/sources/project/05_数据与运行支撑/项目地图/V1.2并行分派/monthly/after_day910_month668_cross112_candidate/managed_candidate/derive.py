"""Reuse the successful Day07/Month33 parent, phase and release with counted scope edits."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "next_after_day909_month667_candidate/managed_day07_month33_candidate"
PINS = {
    "controller.py": "a409b605a20f8da71841fd38513432d2e3a6b57fa734348e903c99651d2b02d3",
    "native.py": "77943f8dee96b44f9c583e6bb93c2dd6f703db73a9e2fc599016fc6ee8007c41",
    "release.py": "476434df1fd62ca63f78b2e8e2862e87e0131ccffa54a70bb678b23618fb131c",
    "month_adapter.py": "e575396f875515f56c61024ffd925401d3ace7a087d17d013aa4be5479d236f2",
    "prepare_pair.py": "6e04dc13af51596f07f8415fba5c0358442d994229143cb3bf5ecd66abbfcd6d",
    "contract.py": "7f542a7056e31a0ccf18c2972607614707c260af9f648420d63dbea65f64d262",
    "preflight_candidate.py": "507db435b7675dc76b2e45852be6c179795083ce3c0e2a799cacecf5df66029d",
    "verify_private.py": "31d41eb4368000894e6fed8370e85412789239af8ea0d4b1b14c138b5e030baa",
    "verify_private_inode.py": "fdba77bb1e5b84e8cdbadf4a84ca539bcd9ba6e7faf1e6acaeef510b513fb11e",
}
JOB = ("day07-month33-after-cross096-104", "day09-month36-after-cross112-120", 1)
EDITS = {
    "controller.py": (JOB,
        ("RUN_DAILY07_2024_AND_MONTH33_2019_AFTER_FISCAL140_AND_CROSS096_104",
         "RUN_DAILY09_2024_AND_MONTH36_2019_AFTER_FISCAL142_AND_CROSS112_120", 1),
        ("wave32_handoff", "wave33_handoff", 1),
        ('queue["fiscal140"]', 'queue["fiscal142"]', 1)),
    "native.py": (("FROZEN, DAY, 61110, 72", "FROZEN, DAY, 63150, 72", 1),
                  ("YEAR=2019, BUCKET=33", "YEAR=2019, BUCKET=36", 1)),
    "release.py": (JOB, ("61110, 72", "63150, 72", 1), ("24034, 1464", "28304, 1464", 1),
        ("ACTUAL_PAIR_DAY07_MONTH33_RELEASED", "ACTUAL_PAIR_DAY09_MONTH36_RELEASED", 1),
        ("wave32_handoff", "wave33_handoff", 2)),
    "month_adapter.py": (),
    "prepare_pair.py": (),
    "contract.py": (
        ("Frozen Day07/2024 and Month33/2019", "Frozen Day09/2024 and Month36/2019", 1),
        ("other39-daily6.07.2024", "other39-daily6.09.2024", 1),
        ("month61.33.2019", "month61.36.2019", 1),
        ("fiscal/wave32_202107_202108_readonly_candidate/managed_candidate/attempt-001",
         "fiscal/after_fiscal140_next_frozen_candidate/managed_candidate/attempt-001", 1),
        ("daily6_after_cross096_07_2024", "daily6_after_cross112_09_2024", 1),
        ("ACTUAL_DAY07_BOARD_002.json", "ACTUAL_DAY09_BOARD_001.json", 1),
        ("c2a0b337b87e9947fbcf72cce1bef3ae05e9b834bddaee622bde44c69673eeba",
         "e8314394bbf5b2fd245f803fdfe84c181b4955521511e07495825a96715d024b", 1),
        ("(DAY, MONTH, DAY, 204, MONTH)", "(DAY, MONTH, DAY, 205, MONTH)", 1),
        ('queue["formal_three_books"] == live["books"], "QUEUE_SCAN_REQUIRES_EXACT_FORMAL_140_909_667"',
         'queue["formal_three_books"] == live["queue_baseline_books"], "QUEUE_SCAN_REQUIRES_ACTUAL_140_910_668_PROOF"', 1),
        ("(61110, 72, 1134)", "(63150, 72, 1349)", 1),
        ("(24034, 1464, MONTH", "(28304, 1464, MONTH", 1),
        ("EXACT_DAY07_MONTH33_SLICE_AND_B_COUNT", "EXACT_DAY09_MONTH36_SLICE_AND_B_COUNT", 1),
        ("MONTH33_", "MONTH36_", 2),
        ("(1134, 73679854, 100663296)", "(1349, 81242646, 100663296)", 1),
        ("ORIGINAL_DAILY07_BOARD_OWNER_OR_BUDGET_MISMATCH", "ORIGINAL_DAILY09_BOARD_OWNER_OR_BUDGET_MISMATCH", 1),
        ('bound_queue = queue | {"fiscal140": live["fiscal"]["final"]}',
         'bound_queue = queue | {"fiscal142": live["fiscal"]["final"], "formal_three_books": live["books"]}', 1),
        ("keys=61110, samples=72", "keys=63150, samples=72", 1),
    ),
    "preflight_candidate.py": (
        ("Day07/Month33", "Day09/Month36", 1),
        ("created after Fiscal140", "from the exact verified 140/910/668 baseline", 1),
        ("DAY07_MONTH33", "DAY09_MONTH36", 2),
        ('"formal_fiscal140"', '"formal_fiscal142"', 1),
        ('"cross096"', '"cross112"', 1),
    ),
    "verify_private.py": (
        ('PRIVATE_SOURCE = DONOR / "verify_private.py"',
         'PRIVATE_SOURCE = DONOR.parents[1] / "next_after_day908_month666_candidate/managed_day06_month31_candidate/verify_private.py"', 1),
        ("private-day07-month33-", "private-day09-month36-", 1),
        ("day07-month33-after-cross096-104", "day09-month36-after-cross112-120", 2),
        ("MONTH33_FROZEN_OWNER_CONTRACT", "MONTH36_FROZEN_OWNER_CONTRACT", 1),
        ('"books": queue["formal_three_books"],', '"books": queue["formal_three_books"], "queue_baseline_books": queue["formal_three_books"],', 1),
    ),
    "verify_private_inode.py": (),
}


def derived(name):
    path = DONOR / name
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != PINS[name]:
        raise ValueError("EXACT_DAY07_MONTH33_SOURCE_DRIFT:" + name)
    data = raw.decode()
    for before, after, width in EDITS[name]:
        actual = data.count(before)
        if actual != width:
            raise ValueError(f"EXACT_DAY09_MONTH36_REBIND_SITE:{name}:{before}:{actual}/{width}")
        data = data.replace(before, after)
    ast.parse(data, filename=name)
    return data


if __name__ == "__main__":
    for name in EDITS:
        data = derived(name)
        path = HERE / name
        if path.is_file():
            if path.read_text() != data:
                raise ValueError("PRESERVE_DIFFERENT_EXISTING_CANDIDATE:" + name)
        else:
            with path.open("x") as stream:
                stream.write(data)
