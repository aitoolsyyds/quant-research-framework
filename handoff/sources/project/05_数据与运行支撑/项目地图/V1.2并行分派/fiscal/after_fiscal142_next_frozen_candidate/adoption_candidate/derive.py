"""Derive task 55's adoption from the byte-pinned task 54 production path."""
import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_fiscal140_next_frozen_candidate/adoption_candidate"
PINS = {
    "adopt.py": "9d53a158e02b93d055ef7716527068434c32b4c0ac3c621a865e00c2fadf54e1",
    "verify_binding.py": "4892a775c28fd4149856de79b5597680d368cb62dc13850c0b51195fdf9c8992",
    "verify_private_journal.py": "df95a3949777be67b73cfbf30fea13668975625d105c8101caed6c41c84d0553",
}
STAGE_SHA = "de83f83c55005ab7e59d9afd636843ad2e80908ca911662117212c35baa21336"
OLD_STAGE = "6ef18f2b2bafcc3bd5ef8399e81d23d3e9ffe0bd47c97b24e7b38a446978b7ae"

ADOPT = (
    ("original D111 task 54", "original D111 task 55"),
    ("e553070eee514bc9ad6850ac1c591df5043019ecc06dbd56f5f34d90113bd5ac", "c4a7927735769b49ac3db6b0e88a30e820df2086264cddc8f3e321deb8241990"),
    ("ACTUAL_MANAGED_PREVIEW_001.json", "ACTUAL_MANAGED_PREVIEW_002.json"),
    ("e49ea0d169ced2ff14bcbaa65623cce1ee4c05e654ff0bdf3be28d651397ee0f", "268199c5976ef9296a51dee41f7a1705469007013320fee5790ba45cb2be9474"),
    (OLD_STAGE, STAGE_SHA),
    ("52e1a739d8628176be9cfddc8bc2bef8ba40d0b6af7788e68b242706504e86e7", "7475c52678c09ac6068990934970d83f0194f144902fcd97e862ee122a880040"),
    ("da0ecb84268d4175bd1b526bdeb903be37f80d85012869ec48e6b47d65b84396", "f14f20b00611c56deb8ae8dd88b1c1212c0a7840b278912c6c72430f218bfb53"),
    ("wave32_202107_202108_readonly_candidate", "after_fiscal140_next_frozen_candidate"),
    ("265d5b5b2d80abf9ea28b4ae7a9fb31a60d74470b040591dca2d3769f81993bd", PINS["adopt.py"]),
    ("50729e8244560a3e883e50503acbb4730dae597c12511381abf2a0697984a668", "a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121"),
    ("63ff4c54ba721e5190379a8598419fbe2fbf88be05ef26a1ade17ba854ed58a3", "dfce0ad6e5582290c30d6b57d54571d4b83a23c1729345543cd1835671eec0c1"),
    ("0269a891a7380e93d4c10bfb245eca510b7ac6769166b4d381231ef209ebe3a5", "0cb68d1bb0ab3ab33ba3fcda061140aa95d3b04744bb30dcb5c2a26f30f573d7"),
    ("COMPUTE_PID, PARENT_PID = 493, 423", "COMPUTE_PID, PARENT_PID = 18455, 18429"),
    ('RESULT_NAME = "PASS_FISCAL_202109_202110_OFFICIAL"', 'RESULT_NAME = "PASS_FISCAL_202111_202112_OFFICIAL"'),
    ("PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE33_EVIDENCE", "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE34_EVIDENCE"),
    ("_wave33_actual_wave32_adoption", "_wave34_actual_wave33_adoption"),
    ("AFTER = managed.BASELINE, (142, 55_629_828)", "AFTER = managed.BASELINE, (144, 56_659_500)"),
    ('value.replace("WAVE32_FISCAL140", "WAVE33_FISCAL142").replace("WAVE32_", "WAVE33_")',
     'value.replace("WAVE33_FISCAL142", "WAVE34_FISCAL144").replace("WAVE33_", "WAVE34_")'),
    ('# The original Wave32 managed receipt', '# The original Wave33 managed receipt'),
    ('"fiscal140"', '"fiscal142"'),
    ('"cross096"', '"cross112"'),
    ('preview["status"] == "WAVE33_READONLY_PREVIEW_READY_FOR_CONTROLLER"', 'preview["status"] == "WAVE34_READONLY_PREVIEW_READY_FOR_CONTROLLER"'),
    ("(1005696, 5832)", "(1029672, 5832)"),
    ("monthly/next_after_day909_month667_candidate/managed_day07_month33_candidate", "monthly/after_day910_month668_cross112_candidate/managed_candidate"),
    ("day07_month33", "day09_month36"),
    ("[910, 54333654]", "[911, 54396804]"),
    ("[668, 19224333]", "[669, 19252637]"),
    ("(54, PREVIOUS, managed.OWNER)", "(55, PREVIOUS, managed.OWNER)"),
    ("WAVE33_EXACT_STAGE_FISCAL140_CROSS096_JOINT910_668_REQUIRED", "WAVE34_EXACT_STAGE_FISCAL142_CROSS112_JOINT911_669_REQUIRED"),
    ("WAIT_ACTUAL_WAVE33_PARENT_A_B_AND_SAME_INODE_RELEASE", "WAIT_ACTUAL_WAVE34_PARENT_A_B_AND_SAME_INODE_RELEASE"),
    ("WAIT_WAVE33_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE", "WAIT_WAVE34_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE"),
    ('"status": "WAVE33_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY"', '"status": "WAVE34_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY"'),
    ('final["status"] == "WAVE32_FISCAL140_READBACK"', 'final["status"] == "WAVE33_FISCAL142_READBACK"'),
    ('formal["status"] == "PASS_FISCAL_202107_202108_OFFICIAL"', 'formal["status"] == "PASS_FISCAL_202109_202110_OFFICIAL"'),
    ('terminal["keys"] == 980262', 'terminal["keys"] == 1005696'),
    ('["fiscal138"]["same_inode_release"]', '["fiscal140"]["same_inode_release"]'),
    ('"wave32_final"', '"wave33_final"'),
    ('"wave32_actual_post"', '"wave33_actual_post"'),
    ("event[\"added_keys\"] == 980_262')\n            .replace", "event[\"added_keys\"] == 1_005_696')\n            .replace"),
    ("prior_delta = 'event[\"added_keys\"] == 951_264'", "prior_delta = 'event[\"added_keys\"] == 980_262'"),
    ('.replace("202107_202108", "202109_202110").replace("WAVE32_", "WAVE33_")',
     '.replace("202109_202110", "202111_202112").replace("WAVE33_", "WAVE34_")'),
    ('.replace("FISCAL_138_MONTH_BASELINE_MOVED", "FISCAL_140_MONTH_BASELINE_MOVED")',
     '.replace("FISCAL_140_MONTH_BASELINE_MOVED", "FISCAL_142_MONTH_BASELINE_MOVED")'),
    ("_wave33_original_three_book_engine", "_wave34_original_three_book_engine"),
    ("accepted_wave32_adoption_driver", "accepted_wave33_adoption_driver"),
    ("WAVE33_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", "WAVE34_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST"),
    ("WAVE33_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", "WAVE34_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE"),
    ("WAVE33_ADOPTION_REFUSED_PRESERVE", "WAVE34_ADOPTION_REFUSED_PRESERVE"),
)
BINDING = (
    ("980_262", "1_005_696"), ("FISCAL_140_MONTH_BASELINE_MOVED", "FISCAL_142_MONTH_BASELINE_MOVED"),
    ("WAVE33_FISCAL142_READBACK", "WAVE34_FISCAL144_READBACK"),
    ('["202107", "202108"]', '["202109", "202110"]'),
    ('["202109"]["keys"]', '["202111"]["keys"]'),
    ('["202110"]["frozen_sample_count"]', '["202112"]["frozen_sample_count"]'),
    ("real_202107_08", "real_202109_10"),
    ("wrong_202109_structural", "wrong_202111_structural"),
    ("wrong_202110_fixed", "wrong_202112_fixed"),
    ("PASS_WAVE33_ORIGINAL_ADOPTION", "PASS_WAVE34_ORIGINAL_ADOPTION"),
)
JOURNAL = (
    ("exact private 140-month", "exact private 142-month"),
    (OLD_STAGE, STAGE_SHA),
    ("fiscal162.202109.202110", "fiscal162.202111.202112"),
    ('{"202109": 499932, "202110": 505764}', '{"202111": 511434, "202112": 518238}'),
    ("(140, 54624132), (142, 55629828)", "(142, 55629828), (144, 56659500)"),
    ('["accepted_bucket_years"] == 910', '["accepted_bucket_years"] == 911'),
    ('["accepted_bucket_years"] == 668', '["accepted_bucket_years"] == 669'),
    ("(1005696, 55629828, 5832)", "(1029672, 56659500, 5832)"),
    ("PRIVATE_142_RECEIPT_DRIFT", "PRIVATE_144_RECEIPT_DRIFT"),
    ("_140_", "_142_"),
    ("_WAVE33_", "_WAVE34_"),
    ("private-wave33-journal-", "private-wave34-journal-"),
    ("WAVE33_PRIVATE_ORIGINAL", "WAVE34_PRIVATE_ORIGINAL"),
)
EDITS = {"adopt.py": ADOPT, "verify_binding.py": BINDING, "verify_private_journal.py": JOURNAL}


def derived(name):
    raw = (DONOR / name).read_bytes()
    if sha256(raw).hexdigest() != PINS[name]:
        raise ValueError("ADOPTION_ORIGINAL_DONOR_CHANGED:" + name)
    text = raw.decode()
    for before, after in EDITS[name]:
        if before not in text:
            raise ValueError("ADOPTION_ORIGINAL_SOURCE_SITE_CHANGED:" + repr(before))
        text = text.replace(before, after)
    ast.parse(text, filename=name)
    return text


if __name__ == "__main__":
    sources = {name: derived(name) for name in EDITS}
    for name, source in sources.items():
        path = HERE / name
        if path.exists():
            if path.read_text() != source:
                raise ValueError("PRESERVE_DIFFERENT_CANDIDATE_SOURCE:" + name)
        else:
            with path.open("x") as stream:
                stream.write(source)
