"""Bind the proven V3 entry to the exact day59/month36-2016 candidate."""
from hashlib import sha256
from pathlib import Path

source = Path(__file__).resolve().parents[1]/"wave15/launch57.py"
raw = source.read_bytes()
assert sha256(raw).hexdigest()=="b8b51fd393ac842595653c329b10f88e844842bbfc9cee551641823924182773"
program = raw.decode()
bindings = (
    ('HERE / "preflight_next.py"', 'HERE / "preflight59.py"'),
    ('preflight-y9p1ppzf/PREFLIGHT.json', 'preflight-mpm7t3ig/PREFLIGHT.json'),
    ('ea6dac74b86915b14478fdd76502aebbf66c91933a3fb92f7bbbd9f381827bc8',
     '356b75da9625c02cafd4a72c777e3d33671f3301c7d0491aeab52d1d3009d2b0'),
    ('monthly/wave25/controller_runs/mp36_dp56_20261208_recovered_v3',
     'monthly/wave27/controller_runs/moderator_after_fiscal201810_11'),
    ('MONTHLY = S.PARALLEL / "monthly/wave26"', 'MONTHLY = S.PARALLEL / "monthly/wave28"'),
    ('PREV_STAGE = HERE.with_name("wave14")', 'PREV_STAGE = HERE.with_name("wave16")'),
    ('"other39-daily6.57.2023", "month61.43.2015", "other39-daily6.56.2023"',
     '"other39-daily6.59.2023", "month61.36.2016", "other39-daily6.58.2023"'),
    ('daily6_wave15_57_2023_run_001', 'daily6_wave17_59_2023_run_001'),
    ('KEYS, SAMPLES = 75840, 72', 'KEYS, SAMPLES = 67452, 72'),
    ('len(refs) == 30', 'len(refs) == 31'),
    ('(KEYS, SAMPLES, 1288)', '(KEYS, SAMPLES, 1319)'),
    ('official_56=', 'official_58='),
    ('acceptance_56=', 'acceptance_58='),
    ('bound["acceptance_56"]', 'bound["acceptance_58"]'),
    ('S.pin(HERE.with_name("wave14") / "launch56.py")', 'S.pin(HERE.with_name("wave16") / "launch58.py")'),
    ('S.pin(HERE / "launch57.py")', 'S.pin(HERE / "launch59.py")'),
    ('    month = W.checked(S.pin(MONTHLY / "PAIR_INTERFACE.json"))\n    settled = month["prior_closed_pair"]',
     '    month = W.checked(S.pin(MONTHLY / "MONTH_CONTROL.json"))\n'
     '    settled = W.checked(month["month"]["source"])["previous_33_2016"]\n'
     '    released = W.checked(settled["same_inode_release"])'),
    ('and parent["controller_result"] == settled["pair"] and parent["native_exit"] == 0',
     'and parent["controller_result"] == settled["pair"] and parent["native_exit"] == 0\n'
     '            and parent["source"] == "ACTUAL_PARENT_WAIT" and released["native_parent_wait"] == settled["parent_wait"]\n'
     '            and released["acquired"] and released["closed"] and released["path"] == str(R.LOCK)\n'
     '            and (released["device"], released["inode"]) == (lock.st_dev, lock.st_ino)'),
    ('pair_parent_wait=settled["parent_wait"])',
     'pair_parent_wait=settled["parent_wait"], same_inode_release=settled["same_inode_release"])'),
    ('EXACT_DAILY57_MONTH43_V3_JOINT_WINDOW', 'EXACT_DAILY59_MONTH36_2016_V3_JOINT_WINDOW'),
)
for before,after in bindings:
    assert program.count(before)==1,before
    program=program.replace(before,after)
exec(compile(program,__file__+":pinned_v3_successor","exec"))
