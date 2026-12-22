"""Wave33 fixed owners, released plans and the actual Fiscal124 contract."""

from borrow import execute

execute(globals(), "contract.py", (
    ('"other39-daily6.63.2023", "month61.36.2017"', '"other39-daily6.00.2024", "month61.43.2017"'),
    ('"fiscal162.201908.201909"', '"fiscal162.202002.202003"'),
    ('["201908", "201909"]', '["202002", "202003"]'),
    ('"fiscal/wave21/controller_candidate/production_candidate_resume_002"',
     '"fiscal/wave24_readonly_candidate/attempt-001"'),
    ('daily6_wave21_63_2023_run_001', 'daily6_wave33_00_2024_run_001'),
    ('"preflight_candidate.py", "review.py", "admission/adopt.py")',
     '"preflight_candidate.py", "review.py", "release.py", "admission/adopt.py")'),
    ("(65790, 72, 1306)", "(59502, 72, 1327)"),
    ("(MONTH, 27084, 1464)", "(MONTH, 24400, 1464)"),
    ("keys=65790, samples=72", "keys=59502, samples=72"),
    ('"wave32": result_ref, "technical_launcher": result["technical_launcher"]',
     '"wave33": result_ref, "cross16_launcher": result["cross16_launcher"]'),
    ('sources["technical_launcher"]', 'sources["cross16_launcher"]'),
    ('pin(FHOME.parent / "FORMAL_ACCEPTANCE.json")',
     'pin(FHOME.parent / "adoption_candidate/FORMAL_ACCEPTANCE.json")'),
    ("EXACT_WAVE32_PAIR_INPUTS", "EXACT_WAVE33_PAIR_INPUTS"),
))
