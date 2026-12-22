"""Use the accepted fiscal journal flow for the frozen April and May pair."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

PREVIOUS_PATH = (
    Path(__file__).resolve().parents[2] / "wave18/adoption_candidate/wave18_adopt.py"
)
original = PREVIOUS_PATH.read_bytes()
assert sha256(original).hexdigest() == "4710e3b2fdd519a8d5b7433f7cfd075427226f6b6f72850b8910bf84f88bdf8a"
source = original.decode()


def bind_once(previous, current):
    global source
    assert source.count(previous) == 1, previous
    source = source.replace(previous, current)


for previous, current in (
    ("import wave18_run as w", "import wave19_run as w"),
    ("prior = w.source.previous", "prior = w.previous.source.previous"),
    ("BASELINE = (110, 42_303_384)", "BASELINE = (112, 43_072_236)"),
    ("EXPECTED = (112, 43_072_236)", "EXPECTED = (114, 43_845_462)"),
    ('KEYS = {"201902": 384_750, "201903": 384_102}',
     'KEYS = {"201904": 385_236, "201905": 387_990}'),
    ('STAGE_SHA = "78ed5761f067f28ca0425c980f8b51645752b3e90193fcd34f399e00d9d022e6"',
     'STAGE_SHA = "1628947b664a67935fddace6471f95b5c8e60f6d25f535336254dde6f45bab24"'),
    ('ORDER_SHA = "ee32028840ff8c5d724992e5fca4b78a1d96dacd5fcc355eb0e29970aae045f2"',
     'ORDER_SHA = "92e735f04089bc42647bfaa127f7f654ee299b28cdc8682f1b4c8205f8b5040e"'),
    ("prior.TASK: prior.HOME / \"FORMAL_ACCEPTANCE.json\",",
     'prior.TASK: prior.HOME / "FORMAL_ACCEPTANCE.json",\n'
     '    w.PRIOR_SCOPE: PREVIOUS_PATH.parent / "FORMAL_ACCEPTANCE.json",'),
    ("compute_id[\"ppid\"] == 29928", 'compute_id["ppid"] == 90653'),
    ('compute_id["pgid"] == 30246', 'compute_id["pgid"] == 90701'),
    ('[30246, compute_id["start_identity"]]', '[90701, compute_id["start_identity"]]'),
    ('"prior_formal": stage["predecessors"]["wave17_formal"],\n'
     '               "prior_terminal": stage["predecessors"]["wave17_native"],\n'
     '               "prior_release": stage["predecessors"]["wave17_release"],',
     '"prior_formal": stage["predecessors"]["previous_fiscal_formal"],\n'
     '               "prior_terminal": stage["baseline"]["prior_terminal_readback"],\n'
     '               "prior_release": stage["baseline"]["prior_same_lock_release"],'),
    ('"cross_release": stage["predecessors"]["cross_exclusive_release"],',
     '"cross_release": stage["predecessors"]["cross_exclusive_release"],\n'
     '               "joint_daily_monthly_formal": stage["predecessors"]["pair_formal"],'),
    ("return prior.adapter_for(*prior.native.check())",
     'return previous_adoption().adapter_for(pin(PREVIOUS_PATH.parent.parent /'
     ' "production_candidate/VERIFICATION.json"))'),
    ('native["fixed_differences"] == 0',
     'w.source.bound(native["production_verification"])["prespecified_differences"] == 0'),
    ('event["added_keys"] == 768_366', 'event["added_keys"] == 768_852'),
):
    bind_once(previous, current)

start = source.index("def prior_readback(state):")
end = source.index("def commands():", start)
prior_review = source[start:end].replace("prior.TASK", "w.PRIOR_SCOPE")
source = source[:start] + prior_review + source[end:]
source = (source.replace("201902_201903", "201904_201905")
          .replace("PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK", "ORIGINAL_STATUS")
          .replace("WAVE18", "WAVE19")
          .replace("ORIGINAL_STATUS", "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK")
          .replace("FISCAL_110_MONTH", "FISCAL_112_MONTH")
          .replace("private_110_month", "private_112_month")
          .replace('"wave17": wave17', '"wave18": previous_formal')
          .replace("wave17 = prior_readback(state)", "previous_formal = prior_readback(state)")
          .replace("WAVE17_FORMAL_", "WAVE18_FORMAL_"))


def previous_adoption():
    spec = spec_from_file_location("_accepted_wave18_adoption", PREVIOUS_PATH)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


exec(compile(source, str(Path(__file__).resolve()), "exec"), globals())
