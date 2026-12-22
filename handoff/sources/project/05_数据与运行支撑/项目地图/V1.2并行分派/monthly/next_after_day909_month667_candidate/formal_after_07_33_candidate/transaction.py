"""Bind only Wave33's original joint journal checks to the exact two new scopes."""
import ast
from functools import cache
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MANAGED = HERE.parent / "managed_day07_month33_candidate"
sys.path.insert(0, str(MANAGED))
from contract import DAY, MONTH, MONTHLY, PAIR, checked, load, need, pin, read
from fiscal_gate import timestamp

ORDER = [MONTH, DAY]
KEYS = {DAY: 61110, MONTH: 24034}
SAMPLES = {DAY: 72, MONTH: 1464}
DAY_AXIS, MONTH_AXIS = "OTHER39_daily6_formal_axis_current", "MONTH61_formal_axis_current"
EVENTS = ["MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1"]
BEFORE = {DAY_AXIS: [909, 54272544], MONTH_AXIS: [667, 19200299]}
AFTER = {DAY_AXIS: [910, 54333654], MONTH_AXIS: [668, 19224333]}
PREVIOUS = MONTHLY / "wave30"
JOURNAL_SOURCE = PREVIOUS / "pair_journal.py"
JOURNAL_SHA = "cf74ae3b394f92a2fdf04ff0e6f846074b944f4aac8d787a7619d2d1435edc11"
TRANSACTION = MONTHLY / "wave31/pair_controller_candidate/admission/adopt.py"
TRANSACTION_SHA = "e68d2c1bd06c081b889ffb531f8b98b66ea1279afef86dde2a7337544dad3145"
W33_ADOPT = MONTHLY / "wave33_candidate/admission/adopt.py"
W33_ADOPT_SHA = "6b27bc489020aef8e69615f0e066d2785e3957179e08f1484240cd30dbe6ea96"
PHYSICAL = PREVIOUS / "accept_pair.py"
PHYSICAL_SHA = "6e5cd5e22da539cee98a6fbb851bfedc89047d71dd9849d0feaf5d54e64eb2f2"
PASS = "NATIVE_PAIR_FORMAL_READBACK_PASSED"


def original_source(path, digest):
    raw = path.read_bytes()
    need(sha256(raw).hexdigest() == digest, "ORIGINAL_JOINT_ACCEPTANCE_SOURCE_CHANGED:" + str(path))
    return raw.decode()


@cache
def journal_module():
    original_source(W33_ADOPT, W33_ADOPT_SHA)
    original_source(JOURNAL_SOURCE, JOURNAL_SHA)
    return load("_day02_month33_original_pair_journal", JOURNAL_SOURCE)


names = {"bytes_pins", "validate_records", "scope_events", "validate_events", "changes_and_readback"}
text = original_source(TRANSACTION, TRANSACTION_SHA)
functions = [fn for fn in ast.parse(text).body if isinstance(fn, ast.FunctionDef) and fn.name in names]
need(len(functions) == len(names), "ORIGINAL_JOURNAL_INTERFACE_NOT_FOUND")
exec(compile(ast.Module(body=functions, type_ignores=[]), str(TRANSACTION), "exec"))


def fixed_coverage(keys, samples):
    return {"structure": {"mode": "full", "expected": keys, "checked": keys, "differences": 0},
            "numeric": {"mode": "prespecified_sample", "expected": samples, "checked": samples, "differences": 0}}


def validate_pair_coverage(business):
    need(set(business) == {"daily", "month"}, "WAVE27_BOTH_REAL_PAIR_BRANCHES_REQUIRED")
    for role, expected in (("daily", DAY), ("month", MONTH)):
        need(business[role]["coverage"] == fixed_coverage(KEYS[expected], SAMPLES[expected])
             and len(business[role]["exits"]) == 2, "WAVE27_REAL_BRANCH_COUNTS_DRIFT:" + expected)
