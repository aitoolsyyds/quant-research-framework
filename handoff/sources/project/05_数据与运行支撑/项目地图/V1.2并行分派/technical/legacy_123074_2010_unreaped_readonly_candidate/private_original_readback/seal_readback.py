"""Seal the exact two-block witness and keep the old native failed-to-reap exit unknown."""
from hashlib import sha256 as digest
from pathlib import Path as NativePath

CANDIDATE = NativePath(__file__).resolve().parent
DONOR = CANDIDATE.parents[1]/"legacy_186049_2010_pure_code_readonly_candidate/private_original_readback/seal_readback.py"
raw = DONOR.read_bytes()
assert digest(raw).hexdigest() == "e0c16ab40c05000b2e093d27273b439f6a8ab74870d442c953b8f36f7cec56a1"
source = raw.decode()
replacements = (
    ("(12, 14220)", "(2, 2528)"),
    ("(14220, 11376, 25596, 0, 86)", "(2528, 77104, 79632, 16, 16)"),
    ("SEALED_186049_2010_ORIGINAL_C140_PREFIX_WITHOUT_FORMAL_CREDIT",
     "SEALED_123074_2010_ORIGINAL_C140_PREFIX_WITHOUT_FORMAL_CREDIT"),
    ('original["old_execution"]["retained_days"], "old_blocks": 12, "old_keys": 14220',
     'original["prefix"]["retained_observations"], "old_blocks": 2, "old_keys": 2528'),
    ('"remaining_blocks": 9, "remaining_keys": 11376, "original_B_full_structure_keys": 25596,',
     '"remaining_blocks": 61, "remaining_keys": 77104, "original_B_full_structure_keys": 79632,'),
    ('"original_B_fixed_numeric_samples": 0, "authorized_new_a_b": False,',
     '"original_B_fixed_numeric_samples": 16, "B_samples_checked": 0, "old_production_exit": None, "authorized_new_a_b": False,'),
    ('    authority = S.authority_document',
     '''    assert readback["old_production_exit"] is None and original["actual_process_custody"]["exit_code"] is None
    authority = S.authority_document'''),
)
for old, new in replacements:
    assert source.count(old) == 1, (old, source.count(old))
    source = source.replace(old, new)
exec(compile(source, str(DONOR), "exec"), globals())
