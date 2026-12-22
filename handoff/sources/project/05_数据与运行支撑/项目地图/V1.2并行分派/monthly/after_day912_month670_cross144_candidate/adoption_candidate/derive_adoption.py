"""Install the exact audited day10/month43 mechanics for day11/month46."""
import ast
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "after_day911_month669_cross128_candidate/adoption_candidate"
DONOR_SHA = "f5c724299607c0a3a0b0592b5f70a7aa6b2b26904c4a63d90665dd148a335b16"
STATUS = "DAY11_MONTH46_FORMAL_ADOPTION_WIRING_ONLY"
PAIR = ["other39-daily6.11.2024", "month61.46.2019"]
OLD_JOB = "day10-month43-after-cross128-136"
JOB = "day11-month46-after-cross144-152"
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
            ("{DAY: 61032, MONTH: 25315}", "{DAY: 67350, MONTH: 35624}"),
            ("{DAY_AXIS: [912, 54457836], MONTH_AXIS: [670, 19277952]}",
             "{DAY_AXIS: [913, 54525186], MONTH_AXIS: [671, 19313576]}"),
            ("{DAY_AXIS: [911, 54396804], MONTH_AXIS: [669, 19252637]}",
             "{DAY_AXIS: [912, 54457836], MONTH_AXIS: [670, 19277952]}"),
        ))
    if name == "adopt.py":
        return edit(text, (
            ("POST_REAL_DAILY10_2024_MONTH43_2019_AFTER_FISCAL144_AND_CROSS128_136",
             "POST_REAL_DAILY11_2024_MONTH46_2019_AFTER_FISCAL146_AND_CROSS144_152"),
            ("DAY10_MONTH43_FORMAL_ADOPTION_WIRING_ONLY", STATUS),
            ("wave34_formal144", "wave35_formal146"), ("fiscal144", "fiscal146"), ("86347", "102974"),
            ("EXACT_PROJECTED_912_670_COUNTS_CHANGED", "EXACT_PROJECTED_913_671_COUNTS_CHANGED"),
        ))
    if name == "proof.py":
        return edit(text, (("DAILY_BUCKET_10_", "DAILY_BUCKET_11_"), ("MONTH43_REAL_", "MONTH46_REAL_")))
    if name == "rehearse_private.py":
        return edit(text, ((OLD_JOB, JOB), ("day10-month43-", "day11-month46-"),
                           ("_911_669", "_912_670"), ("DAY10_MONTH43", "DAY11_MONTH46")))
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
        raise ValueError("EXACT_DAY10_MONTH43_ADOPTION_RELEASE_DRIFT")
    baseline = json.loads((DONOR / "RELEASE.json").read_bytes())
    for name in FILES:
        before = DONOR / name
        if pin(before) != baseline["members"][name]:
            raise ValueError("EXACT_ACCEPTED_DAY10_MONTH43_SOURCE_DRIFT:" + name)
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
