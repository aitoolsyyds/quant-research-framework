"""Rehearse and post June and July through the previously accepted fiscal journal."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

DRIVER = Path(__file__).resolve()
WAVE = DRIVER.parents[1]
FISCAL = WAVE.parent
TEMPLATE = FISCAL / "wave18/adoption_candidate/wave18_adopt.py"
PREVIOUS = FISCAL / "wave19/adoption_candidate/wave19_adopt.py"
sys.path.insert(0, str(WAVE))


def previous_adoption():
    assert sha256(PREVIOUS.read_bytes()).hexdigest() == "ea5f7aeab99a79d78fac213f9eaee9ddce9c9b5f6da05695282699fd4ef5ae0f"
    spec = spec_from_file_location("_accepted_wave19_adoption", PREVIOUS)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


original = TEMPLATE.read_bytes()
assert sha256(original).hexdigest() == "4710e3b2fdd519a8d5b7433f7cfd075427226f6b6f72850b8910bf84f88bdf8a"
source = original.decode()


def bind_once(before, after):
    global source
    assert source.count(before) == 1, before
    source = source.replace(before, after)


for before, after in (
    ("import wave18_run as w", "import wave20_run as w"),
    ("prior = w.source.previous", "prior = w.previous.previous.source.previous"),
    ("BASELINE = (110, 42_303_384)", "BASELINE = (114, 43_845_462)"),
    ("EXPECTED = (112, 43_072_236)", "EXPECTED = (116, 44_623_548)"),
    ('KEYS = {"201902": 384_750, "201903": 384_102}', 'KEYS = {"201906": 389_286, "201907": 388_800}'),
    ('STAGE_SHA = "78ed5761f067f28ca0425c980f8b51645752b3e90193fcd34f399e00d9d022e6"',
     'STAGE_SHA = w.A.read(w.BOARD / "LAUNCH.json")["staged"]["sha256"]'),
    ('ORDER_SHA = "ee32028840ff8c5d724992e5fca4b78a1d96dacd5fcc355eb0e29970aae045f2"',
     'ORDER_SHA = w.A.read(w.BOARD / "LAUNCH.json")["order"]["sha256"]'),
    ('prior.TASK: prior.HOME / "FORMAL_ACCEPTANCE.json",',
     'prior.TASK: prior.HOME / "FORMAL_ACCEPTANCE.json",\n'
     '    w.previous.PRIOR_SCOPE: FISCAL / "wave18/adoption_candidate/FORMAL_ACCEPTANCE.json",\n'
     '    w.previous.SCOPE: PREVIOUS.parent / "FORMAL_ACCEPTANCE.json",'),
    (' == compute_id["ppid"] == 29928', ' == compute_id["ppid"]'),
    (' == compute_id["pgid"] == 30246', ' == compute_id["pgid"]'),
    ('[30246, compute_id["start_identity"]]', '[compute["pid"], compute_id["start_identity"]]'),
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
     'return previous_adoption().adapter_for(pin(PREVIOUS.parent.parent / "production_candidate/VERIFICATION.json"))'),
    ('native["fixed_differences"] == 0', 'w.source.bound(native["production_verification"])["prespecified_differences"] == 0'),
    ('event["added_keys"] == 768_366', 'event["added_keys"] == 773_226'),
):
    bind_once(before, after)

start = source.index("def prior_readback(state):")
end = source.index("def commands():", start)
source = source[:start] + source[start:end].replace("prior.TASK", "w.previous.SCOPE") + source[end:]
source = (source.replace("201902_201903", "201906_201907")
          .replace("PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK", "ORIGINAL_TERMINAL_STATUS")
          .replace("WAVE18", "WAVE20")
          .replace("ORIGINAL_TERMINAL_STATUS", "PASS_ACTUAL_WAVE18_PARENT_AND_A_B_AND_SAME_INODE_READBACK")
          .replace("private_110_month", "private_114_month")
          .replace('"wave17": wave17', '"previous_fiscal": previous_formal')
          .replace("wave17 = prior_readback(state)", "previous_formal = prior_readback(state)")
          .replace("WAVE17_FORMAL_", "WAVE19_FORMAL_"))

exec(compile(source, str(DRIVER), "exec"), globals())
