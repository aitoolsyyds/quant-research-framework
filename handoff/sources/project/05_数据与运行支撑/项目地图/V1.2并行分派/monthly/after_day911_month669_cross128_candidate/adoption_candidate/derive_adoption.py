"""Rebind the sealed day09/month36 adoption mechanics for day10/month43."""
import ast
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_day910_month668_cross112_candidate/adoption_candidate"
DONOR_SHA = "a09f7985d9e8d01863c4bce7607f8a9e84805df918e836b8d04c4ec13a9efd3a"
STATUS = "DAY10_MONTH43_FORMAL_ADOPTION_WIRING_ONLY"
PAIR = ["other39-daily6.10.2024", "month61.43.2019"]
OLD_JOB = "day09-month36-after-cross112-120"
JOB = "day10-month43-after-cross128-136"
FILES = ("adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py", "rehearse_private.py")


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def edit(text, changes):
    for old, new in changes:
        if old not in text:
            raise ValueError("EXACT_PREVIOUS_ADOPTION_SITE_CHANGED:" + old)
        text = text.replace(old, new)
    return text


def transform(name, text):
    if name == "transaction.py":
        return edit(text, (
            ("{DAY: 63150, MONTH: 28304}", "{DAY: 61032, MONTH: 25315}"),
            ("{DAY_AXIS: [911, 54396804], MONTH_AXIS: [669, 19252637]}",
             "{DAY_AXIS: [912, 54457836], MONTH_AXIS: [670, 19277952]}"),
            ("{DAY_AXIS: [910, 54333654], MONTH_AXIS: [668, 19224333]}",
             "{DAY_AXIS: [911, 54396804], MONTH_AXIS: [669, 19252637]}"),
        ))
    if name == "adopt.py":
        return edit(text, (
            ("POST_REAL_DAILY09_2024_MONTH36_2019_AFTER_FISCAL142_AND_CROSS112_120",
             "POST_REAL_DAILY10_2024_MONTH43_2019_AFTER_FISCAL144_AND_CROSS128_136"),
            ("DAY09_MONTH36_FORMAL_ADOPTION_WIRING_ONLY", STATUS),
            ("wave33_formal142", "wave34_formal144"), ("fiscal142", "fiscal144"), ("91454", "86347"),
            ("EXACT_PROJECTED_911_669_COUNTS_CHANGED", "EXACT_PROJECTED_912_670_COUNTS_CHANGED"),
        ))
    if name == "proof.py":
        return edit(text, (("DAILY_BUCKET_09_", "DAILY_BUCKET_10_"), ("MONTH36_REAL_", "MONTH43_REAL_")))
    if name == "rehearse_private.py":
        return edit(text, ((OLD_JOB, JOB), ("day09-month36-", "day10-month43-"),
                           ("_910_668", "_911_669"), ("DAY09_MONTH36", "DAY10_MONTH43")))
    return text


def create_exact(path, answer):
    if path.exists():
        if path.read_text() != answer:
            raise ValueError("PRESERVE_DIFFERENT_CANDIDATE_REVISION:" + path.name)
    else:
        with path.open("x") as stream:
            stream.write(answer)


def prepare():
    anchor = pin(DONOR / "RELEASE.json")
    if anchor["sha256"] != DONOR_SHA:
        raise ValueError("EXACT_DAY09_MONTH36_ADOPTION_RELEASE_DRIFT")
    baseline = json.loads((DONOR / "RELEASE.json").read_bytes())
    for name in FILES:
        before = DONOR / name
        if pin(before) != baseline["members"][name]:
            raise ValueError("EXACT_ACCEPTED_DAY09_MONTH36_SOURCE_DRIFT:" + name)
        answer = transform(name, before.read_text())
        ast.parse(answer)
        create_exact(HERE / name, answer)
    release = {"status": STATUS, "pair": PAIR, "previous_accepted_release": anchor, "formal_credit": 0,
               "members": {name: pin(HERE / name) for name in (*FILES, "baseline.py", "custody.py", "derive_adoption.py")}}
    target = HERE / "RELEASE.json"
    create_exact(target, json.dumps(release, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(pin(target), ensure_ascii=False))


if __name__ == "__main__":
    prepare()
