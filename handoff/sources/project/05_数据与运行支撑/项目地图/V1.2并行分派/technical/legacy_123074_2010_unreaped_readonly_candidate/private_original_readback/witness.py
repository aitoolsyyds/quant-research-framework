"""Read the two approved 123074/2010 commits using the same witnessed C140 reader."""
from hashlib import sha256 as digest
from pathlib import Path as NativePath

CANDIDATE = NativePath(__file__).resolve().parent
TECHNICAL = CANDIDATE.parents[1]
DONOR = TECHNICAL/"legacy_186049_2010_pure_code_readonly_candidate/private_original_readback/witness.py"
raw = DONOR.read_bytes()
assert digest(raw).hexdigest() == "9aa4182bda4c065cb7b7313cb373d20d6ec54f83502c61a6a8a09619a18afe99"
source = raw.decode()
replacements = (
    ('HERE.parent/"ACTUAL_PREVIEW_003.json"', 'HERE.parent/"ACTUAL_READBACK.json"', 1),
    ('f7ed27bd1535072bc636d0e376bb327f335b0848f96beb00f1dd041a356b1a47', '9f620c75496111ed842063b060f6846b36720e5effafaca521612d382a1eef60', 1),
    ('186049', '123074', 6),
    ('tech265.01.2010', 'tech265.02.2010', 1),
    ('report["market_or_D74_or_old_product_body_reads"]', 'report["market_prepared_or_old_product_body_reads"]', 1),
    ('''    original, metadata, calendar = (report[n] for n in ("old_execution", "frozen", "public_calendar_control"))
    blocks = original["retained_blocks"]
''', '''    original, metadata = (report[n] for n in ("prefix", "lineage"))
    assert report["actual_process_custody"]["exit_code"] is None
    assert report["actual_process_custody"]["status"] == "OLD_IDENTITIES_NOT_LIVE_NO_ORIGINAL_WAIT_OR_TERMINAL"
    scope_root = NativePath(metadata["frozen_targets"]["path"]).parent
    calendar = S.load(S.pin(scope_root/"SCOPE_READY.json"))["calendar"]
    assert calendar["sha256"] == "da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14"
    blocks = original["committed_blocks"]
''', 1),
    ('list(range(80, 35, -4)) and original["missing_offsets"] == list(range(32, -1, -4))',
     '[248, 244] and original["remaining_blocks"] == list(range(240, -1, -4))', 1),
    ('len(blocks) == 12 and original["retained_keys"] == 14220 and original["planned_keys"] == 25596',
     'len(blocks) == 2 and original["retained_keys"] == 2528 and metadata["component_keys"] == 79632', 1),
    ('Path(original["native_owner"])', 'Path(original["owner"])', 1),
    ('row["commit"]', 'row["metadata"]', 1),
    ('S.load(original["old_binding"])', 'S.load(S.pin(owner.parent/"SCOPE.json"))', 1),
    ('block["payload_metadata_only"]', 'original["metadata_only_tables"]', 1),
    ('original["coordinate_sidecar_metadata_only"]', 'original["coordinate_window_metadata_only"]', 1),
    ('len(data) == 86 and len(metadata_before) == 84', 'len(data) == 16 and len(metadata_before) == 14', 1),
    ('metadata["generic_plan"]', 'metadata["original_generic_plan"]', 1),
    ('generic.bound("adapter", Path(metadata["approved_scope_metadata"]["path"]).parent)', 'generic.bound("adapter", scope_root)', 1),
    ('metadata["target_plan"]', 'metadata["frozen_targets"]', 1),
    ('len(days) == 81', 'len(days) == 252', 1),
    ('("2010", 1, 316, 25596)', '("2010", 2, 316, 79632)', 1),
    ('''    assert not [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if row["key"][1] == "SHARADAR:123074" and row["key"][0] in days]''',
     '''    fixed = [row for row in oracle["expected_rows"] + oracle.get("stc_expected_rows", [])
             if row["key"][1] == "SHARADAR:123074" and row["key"][0] in days]
    assert len(fixed) == 16 and all(row["state"] == "FINITE" for row in fixed)''', 1),
    ('len(attested["blocks"]) == 12 and sum(attested["original_prefix_states"].values()) == 14220',
     'len(attested["blocks"]) == 2 and sum(attested["original_prefix_states"].values()) == 2528', 1),
    ('"old_keys": 14220, "remaining_keys": 11376, "original_b_structure_keys": 25596, "original_b_fixed_numeric_samples": 0',
     '"old_keys": 2528, "remaining_keys": 77104, "original_b_structure_keys": 79632, "original_b_fixed_numeric_samples": 16, "old_production_exit": None', 1),
    ('"old_commit_count": 12, "old_keys": 14220', '"old_commit_count": 2, "old_keys": 2528', 1),
    ('"missing_offsets": original["missing_offsets"]', '"missing_offsets": original["remaining_blocks"]', 1),
)
for old, new, expected in replacements:
    assert source.count(old) == expected, (old, source.count(old), expected)
    source = source.replace(old, new)
exec(compile(source, str(DONOR), "exec"), globals())
