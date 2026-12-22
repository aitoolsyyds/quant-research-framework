"""Bind the audited daily and monthly plans to their production scopes."""
from reuse import execute

execute(globals(), (
    ('"other39-daily6.60.2023", "month61.43.2016"', '"other39-daily6.61.2023", "month61.31.2017"'),
    ('"fiscal162.201902.201903"', '"fiscal162.201904.201905"'),
    ('["201902", "201903"]', '["201904", "201905"]'),
    ('"fiscal/wave18/production_candidate"', '"fiscal/wave19/production_candidate"'),
    ("daily6_wave18_60_2023_run_001", "daily6_wave19_61_2023_run_001"),
    ("09be1154b7edf12e77d0c90b9111affceb5434a75c1a539bbb2d322e3a34bb07",
     "f8aef104a565c2405ef3b51b44f077398dba4060b8be1b26c2f6afc28d036374"),
    ('"native.py", "month_adapter.py")', '"native.py", "month_adapter.py", "reuse.py")'),
    ('result_ref = pin(WAVE / "RESULT.json")', 'result_ref = pin(WAVE / "PAIR_INPUTS.json")'),
    ('result["recommended_candidate_pair"]', 'result["pair"]'),
    ('obs = result["actual_predecessors"]', 'obs = result["fiscal"]'),
    ('for source_ref in obs["fiscal_refs"].values()', 'for source_ref in obs["refs"].values()'),
    ("(70614, 72, 1243)", "(62598, 72, 1273)"),
    ("(MONTH, 25681, 1464)", "(MONTH, 27267, 1464)"),
    ('obs["lock"]["path"]', 'obs["shared_lock"]["path"]'),
    ("keys=70614, samples=72", "keys=62598, samples=72"),
    ('pin(FHOME / "RESULT.json"), **obs["fiscal_refs"]',
     'pin(FHOME.parent / "adoption_candidate/RESULT.json"), **obs["refs"]'),
    ('shared_lock=obs["lock"], resource_group=result["resource"]["expected_caps"]',
     'shared_lock=obs["shared_lock"], resource_group=result["resources"]'),
), delete=('    sources["failed_dispatch"]', '    for ref in (sources["previous_pair_result"]'))
