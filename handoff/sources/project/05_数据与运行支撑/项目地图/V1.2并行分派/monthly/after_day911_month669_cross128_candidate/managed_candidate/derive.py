"""Retarget the actual Day09/Month36 scheduler to one next frozen pair."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_day910_month668_cross112_candidate/managed_candidate"
PINS = {
    "controller.py": "55e4e890a04f482f2a95f387312ffee05bb72087d4c440552ca8e8ef4f9af64d",
    "contract.py": "4c40d066566e4923bb8e8e7ddba4e47b78f8b061b73e015e248025c1b91dd812",
    "fiscal_gate.py": "7286d6c9fec9ad338a05c8c9b5b83e26fa94051aee450b586a4a2324742c3f10",
    "release.py": "3caa2055e942bfd8272ca1f56f0c6dff75e9bd8b7f2fce2728fabe569f350a97",
    "native.py": "8a4211eea8898b143cd3a350858dce3179a82c3703988417294acd8f613e4d1b",
    "month_adapter.py": "e575396f875515f56c61024ffd925401d3ace7a087d17d013aa4be5479d236f2",
    "prepare_pair.py": "6e04dc13af51596f07f8415fba5c0358442d994229143cb3bf5ecd66abbfcd6d",
    "preflight_candidate.py": "8184a8d65655c84db43271db5ec0e8db79cb42fabf843f6140e456ea6e94d45e",
    "verify_private.py": "2c630e3f2b2a320026797ab509f534d9da0a70b83964a349deb1c9a142f05b8f",
    "verify_private_inode.py": "fdba77bb1e5b84e8cdbadf4a84ca539bcd9ba6e7faf1e6acaeef510b513fb11e",
    "verify_private_parallel.py": "002d2913a3ca659adab1fe9aa74b6a0ea2ad3c89dc875d7ba3d47e12dcac5161",
}
JOB = ("day09-month36-after-cross112-120", "day10-month43-after-cross128-136", 1)
EDITS = {
    "controller.py": (JOB,
        ("RUN_DAILY09_2024_AND_MONTH36_2019_AFTER_FISCAL142_AND_CROSS112_120",
         "RUN_DAILY10_2024_AND_MONTH43_2019_AFTER_FISCAL144_AND_CROSS128_136", 1),
        ("wave33_handoff", "wave34_handoff", 1),
        ('queue["fiscal142"]', 'queue["fiscal144"]', 1)),
    "contract.py": (
        ("Frozen Day09/2024 and Month36/2019", "Frozen Day10/2024 and Month43/2019", 1),
        ("other39-daily6.09.2024", "other39-daily6.10.2024", 1),
        ("month61.36.2019", "month61.43.2019", 1),
        ("fiscal/after_fiscal140_next_frozen_candidate", "fiscal/after_fiscal142_next_frozen_candidate", 1),
        ("daily6_after_cross112_09_2024", "daily6_after_cross128_10_2024", 1),
        ("ACTUAL_DAY09_BOARD_001.json", "ACTUAL_DAY10_BOARD_002.json", 1),
        ("e8314394bbf5b2fd245f803fdfe84c181b4955521511e07495825a96715d024b",
         "5ace64b9f04266f65a974ee293812c354f376a1fef879409ce27bb2b96317387", 1),
        ('"readback-001"', '"readback-002"', 1),
        ("(DAY, MONTH, DAY, 205, MONTH)", "(DAY, MONTH, DAY, 206, MONTH)", 1),
        ("140_910_668", "142_911_669", 1),
        ("(63150, 72, 1349)", "(61032, 72, 1184)", 1),
        ("(28304, 1464, MONTH", "(25315, 1464, MONTH", 1),
        ("EXACT_DAY09_MONTH36_SLICE_AND_B_COUNT", "EXACT_DAY10_MONTH43_SLICE_AND_B_COUNT", 1),
        ("MONTH36_", "MONTH43_", 2),
        ("(1349, 81242646, 100663296)", "(1184, 80524855, 100663296)", 1),
        ("ORIGINAL_DAILY09_BOARD_OWNER_OR_BUDGET_MISMATCH", "ORIGINAL_DAILY10_BOARD_OWNER_OR_BUDGET_MISMATCH", 1),
        ('{"fiscal142": live["fiscal"]["final"]', '{"fiscal144": live["fiscal"]["final"]', 1),
        ("keys=63150, samples=72", "keys=61032, samples=72", 1),
        ('sources = refs | {"pair_predecessor_release": original_release,',
         'sources = refs | {"pair_live_custody": pin(WAVE / "custody.py"), "pair_predecessor_release": original_release,', 1),
    ),
    "fiscal_gate.py": (
        ("Wave33 Fiscal142", "Wave34 Fiscal144", 1), ("original completed Cross112", "original completed Cross128", 1),
        ("e272819bb2aad0b3aeb11e8733474a6a78d794a072c0ab3b6d319d2b825536e6", "edb680205205f04058131278a9e79c38ca3be1eec840d17ca4ce5ad90a0108e7", 1),
        ("63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3",
         "dfce0ad6e5582290c30d6b57d54571d4b83a23c1729345543cd1835671eec0c1", 1),
        ("day09_month36", "day10_month43", 2), ("exact_cross112", "exact_cross128", 1),
        ("(142, 55_629_828)", "(144, 56_659_500)", 1), ('["202109", "202110"]', '["202111", "202112"]', 1),
        ("(910, 54_333_654)", "(911, 54_396_804)", 1), ("(668, 19_224_333)", "(669, 19_252_637)", 1),
        ("910_668", "911_669", 2), ("140_911_669", "142_911_669", 1),
        ("FISCAL142", "FISCAL144", 3), ("FORMAL142", "FORMAL144", 1),
        ("EXACT_142_FISCAL_PROGRESS", "EXACT_144_FISCAL_PROGRESS", 1),
        ("CROSS112", "CROSS128", 4), ("WAVE33_", "WAVE34_", 4), ("wave33_handoff", "wave34_handoff", 1),
        ('current["current_books_at_admission"]', 'current["baseline_books"]', 1),
        ('current["original_parent_pid"]', 'current["parent_pid"]', 1),
        ('queue["fiscal142"]', 'queue["fiscal144"]', 1), ('LIVE_DAY09_MONTH36', 'LIVE_DAY10_MONTH43', 1),
    ),
    "release.py": (JOB, ("63150, 72", "61032, 72", 1), ("28304, 1464", "25315, 1464", 1),
                   ("ACTUAL_PAIR_DAY09_MONTH36_RELEASED", "ACTUAL_PAIR_DAY10_MONTH43_RELEASED", 1),
                   ("wave33_handoff", "wave34_handoff", 2)),
    "native.py": (("FROZEN, DAY, 63150, 72", "FROZEN, DAY, 61032, 72", 1),
                  ("YEAR=2019, BUCKET=36", "YEAR=2019, BUCKET=43", 1)),
    "month_adapter.py": (),
    "prepare_pair.py": (),
    "preflight_candidate.py": (("Day09/Month36", "Day10/Month43", 1),
        ("140/910/668", "142/911/669", 1),
        ("DAY09_MONTH36", "DAY10_MONTH43", 2),
        ('"formal_fiscal142"', '"formal_fiscal144"', 1),
        ('"cross112"', '"cross128"', 1)),
    "verify_private.py": (("private-day09-month36-", "private-day10-month43-", 1),
        (JOB[0], JOB[1], 2), ("MONTH36_FROZEN_OWNER_CONTRACT", "MONTH43_FROZEN_OWNER_CONTRACT", 1)),
    "verify_private_inode.py": (),
    "verify_private_parallel.py": (),
}


def main():
    for name, edits in EDITS.items():
        source = DONOR / name
        data = source.read_bytes()
        if source.resolve() != source or sha256(data).hexdigest() != PINS[name]:
            raise ValueError("PINNED_DAY09_MONTH36_SOURCE_CHANGED:" + name)
        body = data.decode()
        for old, new, count in edits:
            if body.count(old) != count:
                raise ValueError(f"EXACT_DAY10_MONTH43_REBIND:{name}:{old}:{body.count(old)}/{count}")
            body = body.replace(old, new)
        ast.parse(body, filename=name)
        target = HERE / name
        if target.is_file():
            if target.read_text() != body:
                raise ValueError("PRESERVE_EXISTING_CANDIDATE:" + name)
        else:
            with target.open("x") as dest:
                dest.write(body)


if __name__ == "__main__":
    main()
