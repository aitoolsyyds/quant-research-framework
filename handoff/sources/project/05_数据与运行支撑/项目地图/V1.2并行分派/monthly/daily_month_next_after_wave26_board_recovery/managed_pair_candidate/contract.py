"""Match the sealed original plan interfaces to the next two fixed owner scopes."""
from borrow import bind

bind(globals(), "contract.py", (
    ('MONTHLY = HERE.parent', 'MONTHLY = HERE.parents[1]'),
    ('"other39-daily6.00.2024", "month61.43.2017"', '"other39-daily6.01.2024", "month61.31.2018"'),
    ('"fiscal162.202002.202003"', '"fiscal162.202006.202007"'),
    ('["202002", "202003"]', '["202006", "202007"]'),
    ('"fiscal/wave24_readonly_candidate/attempt-001"', '"fiscal/wave26_next_frozen_candidate/attempt-001"'),
    ('ROOT / "因子研究与量化选股/V1.2全量验收/daily6_wave33_00_2024_run_001"', 'ROOT / "因子研究与量化选股/V1.2全量验收/daily6_after_fiscal128_01_2024_run_002"'),
    ('"borrow.py", "prepare_pair.py", "preflight_candidate.py", "review.py", "release.py", "admission/adopt.py"',
     '"borrow.py", "prepare_pair.py", "preflight_candidate.py", "live_queue.py", "release.py"'),
    ('(59502, 72, 1327)', '(69306, 72, 1378)'),
    ('(MONTH, 24400, 1464)', '(MONTH, 27267, 1464)'),
    ('keys=59502, samples=72', 'keys=69306, samples=72'),
    ('"wave33": result_ref, "cross16_launcher": result["cross16_launcher"]',
     '"new_pair": result_ref, "wave26_launcher": result["wave26_launcher"]'),
    ('sources["cross16_launcher"]', 'sources["wave26_launcher"]'),
    ('"EXACT_WAVE33_PAIR_INPUTS"', '"EXACT_DAY01_MONTH31_PAIR_INPUTS"'),
))
