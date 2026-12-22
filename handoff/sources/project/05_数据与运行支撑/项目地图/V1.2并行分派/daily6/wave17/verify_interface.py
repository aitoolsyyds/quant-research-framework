"""Run the proven V3 interface checks with the exact Day59 and month36/2016 bindings."""
from hashlib import sha256
from pathlib import Path

source58 = Path(__file__).resolve().parents[1]/"wave16/verify_interface.py"
original58 = source58.read_bytes()
assert sha256(original58).hexdigest()=="80e650cca1fd7012e2cece4afcd2adb69d3ead39534953d9305e848e464200e5"
program58 = original58.decode()
replacements = (
    ('LANES / "monthly/wave27"', 'LANES / "monthly/wave28"'),
    ('"launch58.py"', '"launch59.py"'),
    ("EXACT_DAILY58_MONTH33_2016_V3_JOINT_WINDOW", "EXACT_DAILY59_MONTH36_2016_V3_JOINT_WINDOW"),
    ("synthetic-daily-58-2023", "synthetic-daily-59-2023"),
    ("PASS_EXACT_DAILY58_V3_ADMISSION_AND_PRIVATE_REGRESSION", "PASS_EXACT_DAILY59_V3_ADMISSION_AND_PRIVATE_REGRESSION"),
    ("MONTH33_2016_PAIR_BINDER_READBACK.json", "MONTH36_2016_PAIR_BINDER_READBACK.json"),
    ("original_v3_month33_2016_pair_binder_readback", "original_v3_month36_2016_pair_binder_readback"),
)
for before,after in replacements:
    assert program58.count(before)==(3 if before=='"launch58.py"' else 1),before
    program58=program58.replace(before,after)
exec(compile(program58,__file__+":isolated_v3_successor","exec"))
