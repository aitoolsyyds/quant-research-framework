"""Derive task 56 adoption from the pinned task 55 physical and transaction path."""

import ast
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_fiscal142_next_frozen_candidate/adoption_candidate"
PINS = {
    "adopt.py": "7c5670b7de6bbc1e7332640124e6697966055785e2fab8fe7d0fbb7d4154e8d4",
    "verify_binding.py": "78970f0e7a6d5de74003039293780d5a5ab32a485ae13774f229ba4c21c0f6c3",
    "verify_private_journal.py": "f1f65d6b6a28affd2ccebe76a8bdc387d789244da5cba368c099e7c364859429",
    "review_month.py": "6be58d17b1f54b99ac6c5c989f4fc748e089901a5fdbeab203055c4a3609fed5",
}
STAGE = ("de83f83c55005ab7e59d9afd636843ad2e80908ca911662117212c35baa21336",
         "4ca7723221fd739f8ad11761850f24eaee9cfbaee4bf411f5c32db020d0ed333")

ADOPT = (
    ("original D111 task 55", "original D111 task 56"),
    ("c4a7927735769b49ac3db6b0e88a30e820df2086264cddc8f3e321deb8241990", "0dc9ced80cb2539e76b4f6fa1d95b084f971b8cab8835043d34dec3abb09c062"),
    ('PREVIEW = MANAGED / "ACTUAL_MANAGED_PREVIEW_002.json"', 'CHAIN_READBACK = HERE / "ACTUAL_PREDECESSORS_001.json"'),
    ("PREVIEW_SHA", "CHAIN_SHA"),
    ("268199c5976ef9296a51dee41f7a1705469007013320fee5790ba45cb2be9474", "545c40017719df7d1df0caf100ff059b8217092161dfe6f07224c42bc3af935f"),
    STAGE,
    ("7475c52678c09ac6068990934970d83f0194f144902fcd97e862ee122a880040", "88c5d5bc29354496e7dfbece943dd41e37d79548bbd863c21c0dc9c553c7b9d6"),
    ("f14f20b00611c56deb8ae8dd88b1c1212c0a7840b278912c6c72430f218bfb53", "05c2859fea246c4b4d5b33f202c758a6f859611bc3378035b828f92fd19ad7f6"),
    ('WAVE.with_name("after_fiscal140_next_frozen_candidate")', 'WAVE.with_name("after_fiscal142_next_frozen_candidate")'),
    ("9d53a158e02b93d055ef7716527068434c32b4c0ac3c621a865e00c2fadf54e1", PINS["adopt.py"]),
    ("a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121", "934359481765a3fc37c068ca861039e96942352adf6ae6831f4098cc8a3ae8fc"),
    ("dfce0ad6e5582290c30d6b57d54571d4b83a23c1729345543cd1835671eec0c1", "a3006fa8225ae6835196c19fab305f9d18df5534c5a6718c1c5140b646ad953e"),
    ("0cb68d1bb0ab3ab33ba3fcda061140aa95d3b04744bb30dcb5c2a26f30f573d7", "31a1c9fe12c4ed96892770c2cb9e23145b439658f54e298e19f04afac9982780"),
    ("COMPUTE_PID, PARENT_PID = 18455, 18429", "COMPUTE_PID, PARENT_PID = 31394, 31366"),
    ('RESULT_NAME = "PASS_FISCAL_202111_202112_OFFICIAL"', 'RESULT_NAME = "PASS_FISCAL_202201_202202_OFFICIAL"'),
    ("PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE34_EVIDENCE", "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE35_EVIDENCE"),
    ("_wave34_actual_wave33_adoption", "_wave35_actual_wave34_adoption"),
    ('MANAGED / "managed.py"', 'MANAGED / "managed_v2.py"'),
    ("AFTER = managed.BASELINE, (144, 56_659_500)", "AFTER = managed.BASELINE, (146, 57_716_226)"),
    ('value.replace("WAVE33_FISCAL142", "WAVE34_FISCAL144").replace("WAVE33_", "WAVE34_")',
     'value.replace("WAVE34_FISCAL144", "WAVE35_FISCAL146").replace("WAVE34_", "WAVE35_")'),
    ('# The original Wave33 managed receipt', '# The original Wave34 managed receipt'),
    ('"fiscal142"', '"fiscal144"'),
    ('"cross112"', '"cross128"'),
    ("monthly/after_day910_month668_cross112_candidate/managed_candidate", "monthly/after_day911_month669_cross128_candidate/managed_candidate"),
    ("day09_month36", "day10_month43"),
    ('preview = exact(PREVIEW, managed.sealed(PREVIEW, CHAIN_SHA))',
     'chain = exact(CHAIN_READBACK, managed.sealed(CHAIN_READBACK, CHAIN_SHA))'),
    ('preview["status"] == "WAVE34_READONLY_PREVIEW_READY_FOR_CONTROLLER"\n         and preview["predecessors"] == trail',
     'chain["status"] == "ACTUAL_SELECTED_FISCAL144_CROSS128_JOINT912_670_VERIFIED"\n         and managed.stage_custody(chain) == trail'),
    ("(1029672, 5832)", "(1056726, 5832)"),
    ("[911, 54396804]", "[912, 54457836]"),
    ("[669, 19252637]", "[670, 19277952]"),
    ('trail["queue"]["effective_ordinal"]', 'trail["queue"]["ordinal"]'),
    ("(55, PREVIOUS, managed.OWNER)", "(56, PREVIOUS, managed.OWNER)"),
    ("WAVE34_EXACT_STAGE_FISCAL142_CROSS112_JOINT911_669_REQUIRED", "WAVE35_EXACT_STAGE_FISCAL144_CROSS128_JOINT912_670_REQUIRED"),
    ('and stage["expected"][p]["frozen_key_sha256"]', '''and stage["expected"][p]["year"] == 2022
             and stage["expected"][p]["ready"] == frozen["verified_original_inputs"]["B_annual_2022"]
             and stage["expected"][p]["expected_rows"] == records[p]["expected_rows_ref_metadata_only"]
             and stage["expected"][p]["frozen_key_sha256"]'''),
    ("WAIT_ACTUAL_WAVE34_PARENT_A_B_AND_SAME_INODE_RELEASE", "WAIT_ACTUAL_WAVE35_PARENT_A_B_AND_SAME_INODE_RELEASE"),
    ("WAIT_WAVE34_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE", "WAIT_WAVE35_NATIVE_TERMINAL_AND_ACTUAL_SAME_INODE_RELEASE"),
    ("WAVE34_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY", "WAVE35_SIGNED_ORIGINAL_PARENT_AND_COMPUTE_READ_ONLY"),
    ('final["status"] == "WAVE33_FISCAL142_READBACK"', 'final["status"] == "WAVE34_FISCAL144_READBACK"'),
    ('formal["status"] == "PASS_FISCAL_202109_202110_OFFICIAL"', 'formal["status"] == "PASS_FISCAL_202111_202112_OFFICIAL"'),
    ('terminal["keys"] == 1005696', 'terminal["keys"] == 1029672'),
    ('["fiscal140"]["same_inode_release"]', '["fiscal142"]["same_inode_release"]'),
    ('"wave33_final"', '"wave34_final"'),
    ('"wave33_actual_post"', '"wave34_actual_post"'),
    ("event[\"added_keys\"] == 1_005_696')\n            .replace", "event[\"added_keys\"] == 1_029_672')\n            .replace"),
    ("prior_delta = 'event[\"added_keys\"] == 980_262'", "prior_delta = 'event[\"added_keys\"] == 1_005_696'"),
    ('.replace("202109_202110", "202111_202112").replace("WAVE33_", "WAVE34_")',
     '.replace("202111_202112", "202201_202202").replace("WAVE34_", "WAVE35_")'),
    ('.replace("FISCAL_140_MONTH_BASELINE_MOVED", "FISCAL_142_MONTH_BASELINE_MOVED")',
     '.replace("FISCAL_142_MONTH_BASELINE_MOVED", "FISCAL_144_MONTH_BASELINE_MOVED")'),
    ("_wave34_original_three_book_engine", "_wave35_original_three_book_engine"),
    ("accepted_wave33_adoption_driver", "accepted_wave34_adoption_driver"),
    ('"managed_actual_preview": pin(PREVIEW)', '"managed_actual_predecessors": pin(CHAIN_READBACK)'),
    ("WAVE34_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST", "WAVE35_READ_ONLY_PLAN_READY_FOR_CONTROLLER_POST"),
    ("WAVE34_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE", "WAVE35_ADOPTION_WAITING_FOR_ACTUAL_EVIDENCE"),
    ("WAVE34_ADOPTION_REFUSED_PRESERVE", "WAVE35_ADOPTION_REFUSED_PRESERVE"),
)

BINDING = (
    ("1_005_696", "1_029_672"), ("FISCAL_142_MONTH_BASELINE_MOVED", "FISCAL_144_MONTH_BASELINE_MOVED"),
    ("WAVE34_FISCAL144_READBACK", "WAVE35_FISCAL146_READBACK"),
    ('["202109", "202110"]', '["202111", "202112"]'),
    ('["202111"]["keys"]', '["202201"]["keys"]'),
    ('["202112"]["frozen_sample_count"]', '["202202"]["frozen_sample_count"]'),
    ("real_202109_10", "real_202111_12"),
    ("wrong_202111_structural", "wrong_202201_structural"),
    ("wrong_202112_fixed", "wrong_202202_fixed"),
    ("PASS_WAVE34_ORIGINAL_ADOPTION", "PASS_WAVE35_ORIGINAL_ADOPTION"),
    ('    rejected = {}', '''    wrong_year = deepcopy(stage)
    wrong_year["expected"]["202201"]["year"] = 2021
    rejected = {}'''),
    ('        "actual_A_argv_claimed_as_B":', '        "2021_oracle_year_for_202201": lambda: adopt.verify_staged_predecessors(wrong_year),\n        "actual_A_argv_claimed_as_B":'),
)

JOURNAL = (
    ("exact private 142-month", "exact private 144-month"), STAGE,
    ("fiscal162.202111.202112", "fiscal162.202201.202202"),
    ('{"202111": 511434, "202112": 518238}', '{"202201": 526176, "202202": 530550}'),
    ("(142, 55629828), (144, 56659500)", "(144, 56659500), (146, 57716226)"),
    ('["accepted_bucket_years"] == 911', '["accepted_bucket_years"] == 912'),
    ('["accepted_bucket_years"] == 669', '["accepted_bucket_years"] == 670'),
    ("(1029672, 56659500, 5832)", "(1056726, 57716226, 5832)"),
    ("PRIVATE_144_RECEIPT_DRIFT", "PRIVATE_146_RECEIPT_DRIFT"),
    ("_142_", "_144_"), ("_WAVE34_", "_WAVE35_"),
    ("private-wave34-journal-", "private-wave35-journal-"),
    ("WAVE34_PRIVATE_ORIGINAL", "WAVE35_PRIVATE_ORIGINAL"),
)

MONTH = (
    ("fiscal162.202111.202112", "fiscal162.202201.202202"),
    ('{"202111": 511_434, "202112": 518_238}', '{"202201": 526_176, "202202": 530_550}'),
    ("PASS_WAVE34_INDEPENDENT_MONTH_READBACK", "PASS_WAVE35_INDEPENDENT_MONTH_READBACK"),
    ('    assert expected == stage["expected"][period]["ready"]',
     '''    assert expected == stage["expected"][period]["ready"] and stage["expected"][period]["year"] == 2022
    assert Path(expected["path"]).name == "expected_2022.json"
    assert expected["sha256"] == "d701183091d3fb4dd3ff1026828312f8a8dc9227d7de6b821300942c259ef8a0"'''),
)

EDITS = {"adopt.py": ADOPT, "verify_binding.py": BINDING, "verify_private_journal.py": JOURNAL, "review_month.py": MONTH}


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
