"""Match the sealed original plan interfaces to the next two fixed owner scopes."""
from borrow import bind

bind(globals(), "contract.py", (
    ('MONTHLY = HERE.parent', 'MONTHLY = HERE.parents[1]'),
    ('"other39-daily6.00.2024", "month61.43.2017"', '"other39-daily6.02.2024", "month61.33.2018"'),
    ('"fiscal162.202002.202003"', '"fiscal162.202008.202009"'),
    ('["202002", "202003"]', '["202008", "202009"]'),
    ('"fiscal/wave24_readonly_candidate/attempt-001"', '"fiscal/wave27_next_frozen_candidate/managed_candidate/attempt-001"'),
    ('ROOT / "因子研究与量化选股/V1.2全量验收/daily6_wave33_00_2024_run_001"', 'ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_fiscal130_02_2024_run_001"'),
    ('"borrow.py", "prepare_pair.py", "preflight_candidate.py", "review.py", "release.py", "admission/adopt.py"',
     '"borrow.py", "prepare_pair.py", "preflight_candidate.py", "live_queue.py", "release.py"'),
    ('(59502, 72, 1327)', '(69360, 72, 1072)'),
    ('(MONTH, 24400, 1464)', '(MONTH, 24705, 1464)'),
    ('keys=59502, samples=72', 'keys=69360, samples=72'),
    ('"wave33": result_ref, "cross16_launcher": result["cross16_launcher"]',
     '"new_pair": result_ref, "wave27_launcher": result["wave27_launcher"]'),
    ('sources["cross16_launcher"]', 'sources["wave27_launcher"]'),
    ('pin(FHOME.parent / "adoption_candidate/FORMAL_ACCEPTANCE.json")',
     'pin(FHOME.parents[1] / "adoption_candidate/FORMAL_ACCEPTANCE.json")'),
    ('"EXACT_WAVE33_PAIR_INPUTS"', '"EXACT_DAY02_MONTH33_PAIR_INPUTS"'),
))
