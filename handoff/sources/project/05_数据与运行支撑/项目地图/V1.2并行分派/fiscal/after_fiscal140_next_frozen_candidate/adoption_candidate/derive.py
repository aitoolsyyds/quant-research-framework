"""Retarget the validated Wave32 fiscal publisher and its private checks."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
FISCAL = HERE.parents[1]
PRIOR = FISCAL / "wave32_202107_202108_readonly_candidate/adoption_candidate"
W31 = FISCAL / "wave31_next_frozen_readonly_candidate/adoption_candidate"
PINS = {
    "adopt.py": "265d5b5b2d80abf9ea28b4ae7a9fb31a60d74470b040591dca2d3769f81993bd",
    "verify_binding.py": "eb740ade006366419d7277bf04af2c1b288ca8deac0082ddbd10698b0a7ec233",
    "verify_private_journal.py": "2fca8dfc5ed389d4715d37ad17fe1cc91d3341f61bbc48d3c145e8c7db66c9e1",
}
STAGE_SHA = "6ef18f2b2bafcc3bd5ef8399e81d23d3e9ffe0bd47c97b24e7b38a446978b7ae"
JOINT_ROOT = 'WAVE.parents[1] / "monthly/next_after_day909_month667_candidate/managed_day07_month33_candidate"'
EDITS = {
    "adopt.py": (
        ("Independently review original Wave32", "Independently review original D111 task 54", 1),
        ("fbf72a583f3aa356f4233590a34adb03c53792a3a9ceacff1ef3e1632e16304d", "e553070eee514bc9ad6850ac1c591df5043019ecc06dbd56f5f34d90113bd5ac", 1),
        ("ACTUAL_PREVIEW_OWNER_FIX_V2.json", "ACTUAL_MANAGED_PREVIEW_001.json", 1),
        ("aefce1a217a39c3b4394a42e44f74745463b9d4d4abef1d0d4d04ff4fba0e2a3", "e49ea0d169ced2ff14bcbaa65623cce1ee4c05e654ff0bdf3be28d651397ee0f", 1),
        ("e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", STAGE_SHA, 1),
        ("108d4b37f36d30cb6e2ff419143d771523e62ed3668693408b1e0473745780fb", "52e1a739d8628176be9cfddc8bc2bef8ba40d0b6af7788e68b242706504e86e7", 1),
        ("f31f3170e6542bacd39a7718ed82060998c344fb35c8bd89f8e5b0ff6d66c444", "da0ecb84268d4175bd1b526bdeb903be37f80d85012869ec48e6b47d65b84396", 1),
        ("wave31_next_frozen_readonly_candidate", "wave32_202107_202108_readonly_candidate", 1),
        ("8285a5379f22eb0eb80149b5b32eca8ee2af6bc1b0578d80e55f081653efe3cb", PINS["adopt.py"], 1),
        ("614d17b0d5c22c807d7fc431d16529f207d038251f1644808df57ed81a6a6157", "50729e8244560a3e883e50503acbb4730dae597c12511381abf2a0697984a668", 1),
        ("0abff7ff4402d0228d8a6705b5646fcc68569b888f6f2179e4728735af5d91e2", "63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3", 1),
        ("f997e5d804fc91699fcd4621a2c6fd5498df16d9cac83f97db63f2c58c5f387a", "0269a891a7380e93d4c10bfb245eca510b7ac6769166b4d381231ef209ebe3a5", 1),
        ("COMPUTE_PID, PARENT_PID = 88014, 87989", "COMPUTE_PID, PARENT_PID = 493, 423", 1),
        ('RESULT_NAME = "PASS_FISCAL_202107_202108_OFFICIAL"', 'RESULT_NAME = "PASS_FISCAL_202109_202110_OFFICIAL"', 1),
        ("PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE32_EVIDENCE", "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE33_EVIDENCE", 1),
        ('_wave32_actual_wave31_adoption', '_wave33_actual_wave32_adoption', 1),
        ("(140, 54_624_132)", "(142, 55_629_828)", 1),
        ('value.replace("WAVE31_FISCAL138", "WAVE32_FISCAL140").replace("WAVE31_", "WAVE32_")',
         'value.replace("WAVE32_FISCAL140", "WAVE33_FISCAL142").replace("WAVE32_", "WAVE33_")', 1),
        ('trail["fiscal138"], trail["cross080"]', 'trail["fiscal140"], trail["cross096"]', 1),
        ("day06_month31", "day07_month33", 9),
        ('"WAVE32_READONLY_PREVIEW_READY_FOR_CONTROLLER"', '"WAVE33_READONLY_PREVIEW_READY_FOR_CONTROLLER"', 1),
        ("(980262, 5832)", "(1005696, 5832)", 1),
        ('managed.sealed(MANAGED / "PREDECESSOR_INPUT.json", LOCATOR_SHA)',
         'managed.sealed(' + JOINT_ROOT + ' / "PREDECESSORS.json", LOCATOR_SHA)', 1),
        ("[909, 54272544]", "[910, 54333654]", 1),
        ("[667, 19200299]", "[668, 19224333]", 1),
        ('''all(joint["cross_predecessor"][key] == cross[key] for key in
                 ("parent_wait", "terminal", "release", "native_phases", "independent_readback"))''',
         'joint["cross_predecessor"] == cross', 1),
        ('trail["queue"]["ordinal"]', 'trail["queue"]["effective_ordinal"]', 1),
        ("(53, PREVIOUS, managed.OWNER)", "(54, PREVIOUS, managed.OWNER)", 1),
        ("WAVE32_EXACT_STAGE_FISCAL138_CROSS080_JOINT909_667_REQUIRED", "WAVE33_EXACT_STAGE_FISCAL140_CROSS096_JOINT910_668_REQUIRED", 1),
        ('final["status"] == "WAVE31_FISCAL138_READBACK"', 'final["status"] == "WAVE32_FISCAL140_READBACK"', 1),
        ('formal["status"] == "PASS_FISCAL_202105_202106_OFFICIAL"', 'formal["status"] == "PASS_FISCAL_202107_202108_OFFICIAL"', 1),
        ('terminal["keys"] == 951264', 'terminal["keys"] == 980262', 1),
        ("ORIGINAL_WAVE31_FORMAL_PARENT_REQUIRED", "ORIGINAL_WAVE32_FORMAL_PARENT_REQUIRED", 1),
        ("ORIGINAL_WAVE31_PRIOR_CUSTODY_DRIFT", "ORIGINAL_WAVE32_PRIOR_CUSTODY_DRIFT", 1),
        ('left = \'               "prior_release": stage["predecessors"]["fiscal136"]["release"],\'',
         'left = \'               "prior_release": stage["predecessors"]["fiscal138"]["same_inode_release"],\'', 1),
        ('"fiscal138"]["same_inode_release"],\n               "wave31_final"',
         '"fiscal140"]["same_inode_release"],\n               "wave32_final"', 1),
        ('"wave32_final": stage["predecessors"]["fiscal138"]["formal"]',
         '"wave32_final": stage["predecessors"]["fiscal140"]["formal"]', 1),
        ('"wave31_actual_post": stage["predecessors"]["fiscal138"]["actual_formal_wait"]',
         '"wave32_actual_post": stage["predecessors"]["fiscal140"]["actual_formal_wait"]', 1),
        ('["cross080"]["terminal"]', '["cross096"]["native_terminal"]', 1),
        ('["cross080"]["release"]', '["cross096"]["same_inode_release"]', 1),
        ('["cross080"]["independent_readback"]', '["cross096"]["independent_readback"]', 1),
        ("prior_delta = 'event[\"added_keys\"] == 910_116'", "prior_delta = 'event[\"added_keys\"] == 951_264'", 1),
        ("replace(prior_delta, 'event[\"added_keys\"] == 951_264')", "replace(prior_delta, 'event[\"added_keys\"] == 980_262')", 1),
        ('.replace("202105_202106", "202107_202108").replace("WAVE31_", "WAVE32_")',
         '.replace("202107_202108", "202109_202110").replace("WAVE32_", "WAVE33_")', 1),
        ('.replace("FISCAL_136_MONTH_BASELINE_MOVED", "FISCAL_138_MONTH_BASELINE_MOVED")',
         '.replace("FISCAL_138_MONTH_BASELINE_MOVED", "FISCAL_140_MONTH_BASELINE_MOVED")', 1),
        ("_wave32_original_three_book_engine", "_wave33_original_three_book_engine", 1),
        ("accepted_wave31_adoption_driver", "accepted_wave32_adoption_driver", 1),
        ("original_main = reuse(older.main)", "original_main = reuse(older.original_main)", 1),
        ("WAIT_ACTUAL_WAVE32_PARENT_A_B_AND_SAME_INODE_RELEASE", "WAIT_ACTUAL_WAVE33_PARENT_A_B_AND_SAME_INODE_RELEASE", 1),
        ("WAIT_WAVE32_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE", "WAIT_WAVE33_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE", 1),
        ("WAVE32_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY", "WAVE33_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY", 1),
        ("WAVE32_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", "WAVE33_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", 1),
        ("WAVE32_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", "WAVE33_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", 1),
        ("WAVE32_ADOPTION_REFUSED_PRESERVE", "WAVE33_ADOPTION_REFUSED_PRESERVE", 1),
    ),
    "verify_binding.py": (
        ("951_264", "980_262", 1),
        ("FISCAL_138_MONTH_BASELINE_MOVED", "FISCAL_140_MONTH_BASELINE_MOVED", 1),
        ("WAVE32_FISCAL140_READBACK", "WAVE33_FISCAL142_READBACK", 1),
        ('other_period["periods"] = ["202105", "202106"]', 'other_period["periods"] = ["202107", "202108"]', 1),
        ('wrong_structure["calendar"]["202107"]', 'wrong_structure["calendar"]["202109"]', 1),
        ('wrong_samples["expected"]["202108"]', 'wrong_samples["expected"]["202110"]', 1),
        ("real_202105_06_scope_in_wrong_stage", "real_202107_08_scope_in_wrong_stage", 1),
        ("wrong_202107_structural_keys", "wrong_202109_structural_keys", 1),
        ("wrong_202108_fixed_samples", "wrong_202110_fixed_samples", 1),
        ("PASS_WAVE32_ORIGINAL_ADOPTION", "PASS_WAVE33_ORIGINAL_ADOPTION", 1),
    ),
    "verify_private_journal.py": (
        ("original fiscal writer and its durable recovery on private 136-month copies", "original fiscal writer and durable recovery on exact private 140-month copies", 1),
        ("managed_retry003/attempt-003/STAGING.json", "managed_candidate/attempt-001/STAGING.json", 1),
        ("57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02", STAGE_SHA, 1),
        ("fiscal162.202105.202106", "fiscal162.202109.202110", 1),
        ('"202105": 471582, "202106": 479682', '"202109": 499932, "202110": 505764', 1),
        ("(136, 52692606), (138, 53643870)", "(140, 54624132), (142, 55629828)", 1),
        ("(951264, 53643870, 5832)", "(1005696, 55629828, 5832)", 1),
        ('"added_keys": 951264', '"added_keys": sum(PERIODS.values())', 1),
        ('["accepted_bucket_years"] == 908', '["accepted_bucket_years"] == 910', 1),
        ('["accepted_bucket_years"] == 666', '["accepted_bucket_years"] == 668', 1),
        ("private-138-journal-", "private-wave33-journal-", 2),
        ("WAVE31_PRIVATE_ORIGINAL", "WAVE33_PRIVATE_ORIGINAL", 1),
        ("LIVE_OFFICIAL_136", "LIVE_OFFICIAL_140", 1),
        ("ORIGINAL_RETRY003", "ORIGINAL_WAVE33", 1),
        ("EXACT_136_MONTH_RETRY003", "EXACT_140_MONTH_WAVE33", 1),
        ("PRIVATE_WRONG_136", "PRIVATE_WRONG_140", 1),
        ("PRIVATE_138_RECEIPT", "PRIVATE_142_RECEIPT", 1),
    ),
}


def derived(name):
    donor = W31 if name == "verify_private_journal.py" else PRIOR
    raw = (donor / name).read_bytes()
    if sha256(raw).hexdigest() != PINS[name]:
        raise ValueError("ORIGINAL_ADOPTION_SOURCE_CHANGED:" + name)
    value = raw.decode()
    for old, new, count in EDITS[name]:
        hits = value.count(old)
        if hits != count:
            raise ValueError(f"EXACT_ADOPTION_REBIND_SITE_CHANGED:{name}:{old}:{hits}/{count}")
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
