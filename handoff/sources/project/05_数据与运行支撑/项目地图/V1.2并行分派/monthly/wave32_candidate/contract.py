"""Wave32 scopes in the already reviewed Wave31 paired contract."""

from borrow import execute

execute(globals(), (
    ('MONTHLY = WAVE.parent', 'MONTHLY = HERE.parent'),
    ('"other39-daily6.62.2023", "month61.33.2017"', '"other39-daily6.63.2023", "month61.36.2017"'),
    ('"fiscal162.201906.201907"', '"fiscal162.201908.201909"'),
    ('["201906", "201907"]', '["201908", "201909"]'),
    ('"fiscal/wave20/production_candidate"', '"fiscal/wave21/controller_candidate/production_candidate_resume_002"'),
    ('daily6_wave20_62_2023_run_001', 'daily6_wave21_63_2023_run_001'),
    ('"reuse.py", "handoff.py", "prepare_pair.py", "preflight_candidate.py"',
     '"borrow.py", "prepare_pair.py", "preflight_candidate.py", "review.py", "admission/adopt.py"'),
    ('"EXACT_WAVE31_PAIR_INPUTS"', '"EXACT_WAVE32_PAIR_INPUTS"'),
    ('(67032, 72, 1175)', '(65790, 72, 1306)'),
    ('(MONTH, 23973, 1464)', '(MONTH, 27084, 1464)'),
    ('keys=67032, samples=72', 'keys=65790, samples=72'),
    ('"wave31": result_ref, "cross_launcher": result["cross_launcher"]',
     '"wave32": result_ref, "technical_launcher": result["technical_launcher"], "custody": result["custody"]'),
    ('sources["cross_launcher"]', 'sources["technical_launcher"]'),
    ('pin(FHOME.parent / "adoption_candidate/RESULT.json")', 'pin(FHOME.parent / "FORMAL_ACCEPTANCE.json")'),
))
