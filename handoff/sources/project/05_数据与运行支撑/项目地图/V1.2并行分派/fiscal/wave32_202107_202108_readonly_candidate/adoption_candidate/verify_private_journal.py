"""Adapt the proven private journal replay to real Wave32's signed baseline."""
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parent.with_name("wave31_next_frozen_readonly_candidate") / "adoption_candidate/verify_private_journal.py"
DONOR_SHA = "2fca8dfc5ed389d4715d37ad17fe1cc91d3341f61bbc48d3c145e8c7db66c9e1"
raw = DONOR.read_bytes()
if DONOR.resolve() != DONOR or sha256(raw).hexdigest() != DONOR_SHA:
    raise ValueError("EXACT_ORIGINAL_PRIVATE_JOURNAL_REPLAY_CHANGED")
source = raw.decode()
changes = (
    ("managed_retry003/attempt-003/STAGING.json", "managed_candidate/attempt-001/STAGING.json", 1),
    ("57aed694dda52756f65b2ca7a053dc7da53ba37b2d55f0231343d5caf80dbf02", "e9fd9b31d4419820df4cff378ba8fc10612943803ffd4e9046f9dc5b9354ad95", 1),
    ("fiscal162.202105.202106", "fiscal162.202107.202108", 1),
    ('"202105": 471582, "202106": 479682', '"202107": 487620, "202108": 492642', 1),
    ("(136, 52692606), (138, 53643870)", "(138, 53643870), (140, 54624132)", 1),
    ("(951264, 53643870, 5832)", "(980262, 54624132, 5832)", 1),
    ('["accepted_bucket_years"] == 908', '["accepted_bucket_years"] == 909', 1),
    ('["accepted_bucket_years"] == 666', '["accepted_bucket_years"] == 667', 1),
    ("private-138-journal-", "private-wave32-journal-", 2),
    ("WAVE31_PRIVATE_ORIGINAL", "WAVE32_PRIVATE_ORIGINAL", 1),
    ("LIVE_OFFICIAL_136", "LIVE_OFFICIAL_138", 1),
    ("ORIGINAL_RETRY003", "ORIGINAL_WAVE32", 1),
    ("EXACT_136_MONTH_RETRY003", "EXACT_138_MONTH_WAVE32", 1),
    ("PRIVATE_WRONG_136", "PRIVATE_WRONG_138", 1),
    ("PRIVATE_138_RECEIPT", "PRIVATE_140_RECEIPT", 1),
)
for old, new, count in changes:
    if source.count(old) != count:
        raise ValueError("EXACT_PRIVATE_JOURNAL_ADAPTER_SITE_CHANGED:" + old)
    source = source.replace(old, new)
exec(compile(source, str(DONOR), "exec"), globals())
