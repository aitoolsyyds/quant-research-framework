"""Bind the new pair and the reviewed branch implementations."""
from reuse import execute

execute(globals(), (
    ('"other39-daily6.61.2023", "month61.31.2017"', '"other39-daily6.62.2023", "month61.33.2017"'),
    ('"fiscal162.201904.201905"', '"fiscal162.201906.201907"'),
    ('["201904", "201905"]', '["201906", "201907"]'),
    ('"fiscal/wave19/production_candidate"', '"fiscal/wave20/production_candidate"'),
    ("daily6_wave19_61_2023_run_001", "daily6_wave20_62_2023_run_001"),
    ('    need(result_ref["sha256"] == SOURCE_HASH, "WAVE29_RESULT_DRIFT")',
     '    need(Path(result_ref["path"]) == HERE / "PAIR_INPUTS.json", "EXACT_WAVE31_PAIR_INPUTS")'),
    ('pin(WAVE / "PAIR_INPUTS.json")', 'pin(HERE / "PAIR_INPUTS.json")'),
    ('"month_adapter.py", "reuse.py")', '"month_adapter.py", "reuse.py", "handoff.py", "prepare_pair.py", "preflight_candidate.py")'),
    ("(62598, 72, 1273)", "(67032, 72, 1175)"),
    ("(MONTH, 27267, 1464)", "(MONTH, 23973, 1464)"),
    ("keys=62598, samples=72", "keys=67032, samples=72"),
    ('sources = {"wave29": result_ref,', 'sources = {"wave31": result_ref, "cross_launcher": result["cross_launcher"],'),
    ('for ref in (sources["previous_pair_result"],', 'for ref in (sources["cross_launcher"], sources["previous_pair_result"],'),
))
