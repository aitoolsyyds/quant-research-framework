"""Rebind the accepted Day06/Month31 formal reader and writer without changing the shared original."""
import ast
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "next_after_day908_month666_candidate/managed_day06_month31_candidate/adoption_candidate"
DONOR_SHA = "a6bcc533c91012ecf8dac14c9fe9373fd8210df4ca558bdcd1cc220bf2c38433"
FILES = ("adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py")
STATUS = "DAY07_MONTH33_FORMAL_ADOPTION_WIRING_ONLY"


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def edit(text, changes):
    for old, new, count in changes:
        if text.count(old) != count:
            raise ValueError("EXACT_ORIGINAL_PAIR_ADOPTION_SITE_CHANGED:" + old)
        text = text.replace(old, new)
    ast.parse(text)
    return text


def transform(name, raw):
    if name == "transaction.py":
        return edit(raw, (
            ("MANAGED = HERE.parent", 'MANAGED = HERE.parent / "managed_day07_month33_candidate"', 1),
            ("{DAY: 57936, MONTH: 27206}", "{DAY: 61110, MONTH: 24034}", 1),
            ("[909, 54272544], MONTH_AXIS: [667, 19200299]",
             "[910, 54333654], MONTH_AXIS: [668, 19224333]", 1),
            ("[908, 54214608], MONTH_AXIS: [666, 19173093]",
             "[909, 54272544], MONTH_AXIS: [667, 19200299]", 1),
        ))
    if name == "adopt.py":
        return edit(raw, (
            ("POST_REAL_DAILY06_2024_MONTH31_2019_AFTER_FISCAL138_AND_CROSS080_088",
             "POST_REAL_DAILY07_2024_MONTH33_2019_AFTER_FISCAL140_AND_CROSS096_104", 1),
            ("DAY06_MONTH31_FORMAL_ADOPTION_WIRING_ONLY", STATUS, 1),
            ("wave31_formal138", "wave32_formal140", 2),
            ("fiscal138", "fiscal140", 4),
            ("85142", "85144", 2),
            ("EXACT_PROJECTED_909_667_COUNTS_CHANGED", "EXACT_PROJECTED_910_668_COUNTS_CHANGED", 1),
        ))
    if name == "proof.py":
        return edit(raw, (
            ("from contract import preview_inputs", "from custody import approved_previews", 1),
            ("preview_inputs()", "approved_previews()", 2),
            ("DAILY_BUCKET_06_NATIVE_MEMBERSHIP_REQUIRED", "DAILY_BUCKET_07_NATIVE_MEMBERSHIP_REQUIRED", 1),
            ("MONTH31_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT", "MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT", 1),
        ))
    return raw


def prepare():
    anchor = pin(DONOR / "RELEASE.json")
    if anchor["sha256"] != DONOR_SHA:
        raise ValueError("EXACT_DAY06_MONTH31_ADOPTION_RELEASE_DRIFT")
    baseline = json.loads((DONOR / "RELEASE.json").read_bytes())
    for name in FILES:
        before = DONOR / name
        if pin(before) != baseline["members"][name]:
            raise ValueError("EXACT_ACCEPTED_DAY06_MONTH31_SOURCE_DRIFT:" + name)
        answer = transform(name, before.read_text())
        out = HERE / name
        if out.is_file():
            if out.read_text() != answer:
                raise ValueError("PRESERVE_DIFFERENT_CANDIDATE_REVISION:" + name)
        else:
            with out.open("x") as stream:
                stream.write(answer)
    value = {"status": STATUS, "pair": ["other39-daily6.07.2024", "month61.33.2019"],
             "previous_accepted_release": anchor, "members": {name: pin(HERE / name) for name in
             (*FILES, "custody.py", "derive_adoption.py")}, "formal_credit": 0}
    target = HERE / "RELEASE.json"
    if target.is_file():
        if json.loads(target.read_bytes()) != value:
            raise ValueError("PRESERVE_DIFFERENT_CANDIDATE_RELEASE")
    else:
       with target.open("x") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
    print(json.dumps(pin(target), ensure_ascii=False))


if __name__ == "__main__":
    prepare()
