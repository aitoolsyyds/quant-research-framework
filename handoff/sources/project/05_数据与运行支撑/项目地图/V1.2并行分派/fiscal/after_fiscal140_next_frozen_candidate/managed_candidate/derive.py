"""Reuse the Wave32 supervisor and private wiring exercises with exact scope edits."""
from hashlib import sha256
from pathlib import Path
import ast

HERE = Path(__file__).resolve().parent
W32 = HERE.parents[1] / "wave32_202107_202108_readonly_candidate/managed_candidate"
PINS = {
    "managed.py": "fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d",
    "verify_private.py": "3bba7a0bf270c9cc13c31630643d93423a88b0270f9ff8fdac1941de46d5016e",
}
CHAIN_SHA = "3436750b18583e79593c533bbdc3e26a5196fbe866a5fcad769d7cd19d9c1ec3"
EDITS = {
    "managed.py": (
        ('"""Run the proven Retry003 fiscal supervisor for the next original D111 owner."""',
         '"""Run the proven Wave32 fiscal supervisor for D111 revised task 54."""', 1),
        ('DONOR = W31 / "managed.py"',
         'W32 = FISCAL / "wave32_202107_202108_readonly_candidate/managed_candidate"\nDONOR = W32 / "managed.py"', 1),
        ("be20626116ea90efc8f68072f6ccbefc736d0f753b6226251c06f7c7525a91ee", PINS["managed.py"], 1),
        ('DONOR_STAGE = W31 / "attempt-003/STAGING.json"', 'DONOR_STAGE = W32 / "attempt-001/STAGING.json"', 1),
        ("57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02", "e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", 1),
        ('FROZEN = FAMILY / "PREFLIGHT.json"', 'FROZEN = FAMILY / "ACTUAL_PREFLIGHT_002.json"', 1),
        ("4d2403664b344ec127f29e30027dfc698b80367223fabf7c2fd425e995e7a60c", "f5928809f830dc67c3d3937d62142b893acd5320bf846ab379e92433fb6c8e94", 1),
        ("6bdc5fb0d8fd0189727c3dfbcf3d9b83628b9bd1dc38bc97692656bf3df0c25d", "df574c2116a804b67dc5aed33f41c4c961e0c63e160c379bd11713246bdd8f3d", 1),
        ("73c50785b535dd741866f75b57fd3161c4ddc5be4e86a9d84ccee1e5f2c8363e", CHAIN_SHA, 1),
        ('"fiscal162.202107.202108", ["202107", "202108"]', '"fiscal162.202109.202110", ["202109", "202110"]', 1),
        ('{"202107": 487620, "202108": 492642}, 980262', '{"202109": 499932, "202110": 505764}, 1005696', 1),
        ('"fiscal162.202105.202106", (138, 53643870)', '"fiscal162.202107.202108", (140, 54624132)', 1),
        ('"other39-daily6.06.2024", "month61.31.2019"', '"other39-daily6.07.2024", "month61.33.2019"', 1),
        ("cross26.00.2017.segment.080_088", "cross26.00.2017.segment.096_104", 1),
        ("c31f975e928c5d456610f84d2b036a5ac1cd8b44d3a6413dc916764eb3239f01", "dd80a8f445e57b628a83361149d6174adab836615d58fe56a44cb7245ac8201d", 1),
        ("_wave32_original_retry003", "_wave33_verified_wave32_supervisor", 1),
        ('frozen["queue"]["ordinal"] == 53', 'frozen["queue"]["effective_ordinal"] == 54', 1),
        ('frozen["queue"]["current_owner"]', 'frozen["queue"]["task_identity"]', 2),
        ('frozen["fixed_samples"]', 'frozen["prespecified_B_samples"]', 1),
        ("ACTUAL_SELECTED_FISCAL138_CROSS080_JOINT909_667_VERIFIED", "ACTUAL_SELECTED_FISCAL140_CROSS096_JOINT910_668_VERIFIED", 1),
        ('fresh["predecessors"]["current_canonical_book_snapshot"]', 'fresh["predecessors"]["three_books"]', 1),
        ("fiscal138", "fiscal140", 3),
        ("cross080", "cross096", 2),
        ("day06_month31", "day07_month33", 5),
        ('(queue["ordinal"], queue["prior"], queue["task_identity"]["new"], queue["role_policy"]["dependencies"])',
         '(queue["effective_ordinal"], queue["prior"], queue["task_identity"]["new"], queue["dependencies"])', 1),
        ("(53, PREVIOUS, OWNER, [])", "(54, PREVIOUS, OWNER, [])", 1),
        ("WAVE32_", "WAVE33_", 15),
        ("FROZEN_53_CONTRACT_REQUIRED", "FROZEN_54_CONTRACT_REQUIRED", 1),
        ("BASELINE138_AND_EXACT_JOINT_POST_REQUIRED", "BASELINE140_AND_EXACT_JOINT_POST_REQUIRED", 1),
        ("ORIGINAL_RETRY003_PREPARATION_PINS_CHANGED", "ORIGINAL_WAVE32_PREPARATION_PINS_CHANGED", 1),
    ),
    "verify_private.py": (
        ('m.P.read(HERE / "ACTUAL_FISCAL138_READBACK.json")', 'm.P.read(HERE / "ACTUAL_CHAIN_001.json")["fiscal140"]', 1),
        ("fiscal138", "fiscal140", 2),
        ("cross080", "cross096", 1),
        ("_wave32_original_namespace_audit", "_wave33_original_namespace_audit", 1),
    ),
}


def derived(name):
    raw = (W32 / name).read_bytes()
    if sha256(raw).hexdigest() != PINS[name]:
        raise ValueError("ORIGINAL_WAVE32_SOURCE_CHANGED:" + name)
    value = raw.decode()
    for old, new, count in EDITS[name]:
        hits = value.count(old)
        if hits != count:
            raise ValueError(f"EXACT_REBIND_SITE_CHANGED:{name}:{old}:{hits}/{count}")
        value = value.replace(old, new)
    ast.parse(value, filename=name)
    return value


if __name__ == "__main__":
    for name in EDITS:
        value = derived(name)
        path = HERE / name
        if path.is_file():
            if path.read_text() != value:
                raise ValueError("PRESERVE_DIFFERENT_SOURCE:" + name)
        else:
            with path.open("x") as stream:
                stream.write(value)
