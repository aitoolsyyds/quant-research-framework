"""Install a scope-only projection of the previously verified A supplement adapter."""
from pathlib import Path
import hashlib
import json
import re
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "wave2/supplement.py"
SOURCE_SHA = hashlib.sha256(SOURCE.read_bytes()).hexdigest()


def main():
    args = sys.argv[1:]
    if args and (len(args) != 1 or not re.fullmatch(r"rerun_[A-Za-z0-9_]{1,30}", args[0])):
        raise ValueError("Use a new name such as rerun_A02")
    new_entry = HERE / (f"a_supplement_{args[0]}.py" if args else "a_supplement.py")
    new_binding = HERE / (f"A_ENTRY_BINDING_{args[0]}.json" if args else "A_ENTRY_BINDING.json")
    text = SOURCE.read_text()
    bindings = '''
HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[1] / "wave3"))
from check_retained import B_HOME, HIST, LEGACY, NATIVE, ORIGINAL, OUT, PIPE, PRIVATE as BASE, SCOPE
from isolated_entry import install_write_boundary
from resume_monthly import checked, doc, module, need, pin, save

PLAN = HERE / "A_SUPPLEMENT_PLAN.json"
WORK = HERE / "native_A"
PHASES = ("input", "expected", "readback", "compare")
'''
    begin = text.index("from isolated_entry import ")
    end = text.index("\n\ndef old_oracle():",begin)
    text = text[:begin] + bindings + text[end:]
    replacements = {
        '"adapter.bootstrap(root,34)"':'"adapter.bootstrap(root,49)"',
        '"b.ACTIVE_BUCKET=34"':'"b.ACTIVE_BUCKET=49"',
        '"mod.original_metadata(r,34,original)"':'"mod.original_metadata(r,49,original)"',
        'owned == WORK / "bucket_34"':'owned == WORK / "bucket_49"',
        'node = doc(BASE / f"{SCOPE}.native_plan.json")\n    original = checked(node["isolated_binding"]["frozen_entry"])':
            'node = doc(LEGACY / f"{SCOPE}.native_plan.json")\n'
            '    original = checked(doc(BASE / "PRECHECK.json")["original_entry"])',
        '    import annual\n    import annual_entry as first':'    import annual_entry as first\n    import annual',
        '"scope": SCOPE, "bucket": 34, "year": 2025, "node": node':'"scope": SCOPE, "bucket": 49, "year": 2012, "node": node',
        'output = BASE / "runs" / SCOPE':'output = OUT',
        'counts = doc(BASE / "VERIFIED.json")["counts"]':
            'b = doc(BASE / "VERIFIED.json")\n    counts = doc(checked(b["new_receipt"]))["observed"]["counts"]',
        '    node = doc(BASE / f"{SCOPE}.native_plan.json")\n    checked(doc(BASE / "VERIFIED.json")["receipt"])':
            '    node = doc(BASE / "NODE.json")\n    checked(doc(BASE / "VERIFIED.json")["new_receipt"])',
    }
    for before,after in replacements.items():
        if text.count(before) != 1:
            raise ValueError(f"Prior adapter drift: {before}")
        text = text.replace(before,after)
    text = text.replace('"2025"', '"2012"')
    begin = text.index('    with LOCK.open("a") as heavy:')
    end = text.index('        for phase in PHASES:',begin)
    text = text[:begin] + '''    with (WORK/"private-supplement.lock").open("xb") as heavy:
        fcntl.flock(heavy, fcntl.LOCK_EX | fcntl.LOCK_NB)
''' + text[end:]
    text = text.replace('import time\n','')
    if args:
        text = text.replace('WORK = HERE / "native_A"', f'WORK = HERE / "{args[0]}"')
    compile(text,str(new_entry),"exec")
    with new_entry.open("x") as f:
        f.write(text)
    digest = hashlib.sha256(text.encode()).hexdigest()
    with new_binding.open("x") as f:
        json.dump({"previous_scope_adapter":str(SOURCE),"previous_sha256":SOURCE_SHA,
                   "new_scope_adapter":str(new_entry),"new_sha256":digest,
                   "global_heavy_lock_used":False,"math_or_tolerance_changed":False,
                   "private_supervision":True},f,indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
