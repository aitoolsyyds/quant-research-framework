"""Rebind the sealed day07/month33 adoption mechanics to actual day09/month36 receipts."""
import ast
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "next_after_day909_month667_candidate/formal_after_07_33_candidate"
DONOR_SHA = "8ad6c35a72711b847524213136a2a0eeb7f5bb0d29a05c2552baf79fe533280b"
STATUS = "DAY09_MONTH36_FORMAL_ADOPTION_WIRING_ONLY"
PAIR = ["other39-daily6.09.2024", "month61.36.2019"]
OLD_JOB = "day07-month33-after-cross096-104"
JOB = "day09-month36-after-cross112-120"
FILES = ("adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py", "custody.py", "rehearse_private.py")
PINS = {
    "CONTRACT_SHA": "ec38c2b6ef1a4d733bce33e823cb5a962b1a69e4e880fe72ef7cdf8ff8584fb2",
    "STAGE_SHA": "0cb68d1bb0ab3ab33ba3fcda061140aa95d3b04744bb30dcb5c2a26f30f573d7",
    "SLOT_SHA": "bab1e8cb7dfb234672834d972fe462cf6e2b5f00fe67dfc5d7111c5b9edaba3f",
    "LAUNCH_SHA": "f66fd3da7922406ce6a82779f4cd9016644e45a68072530e7f8ab6c2482922e2",
    "REQUEST_SHA": "f11823eb2d0aed4e068a9e86db33ccf66a656551b2e34458c3858351aff241ee",
    "ACQUISITION_SHA": "5609429310b49c7c33e33e97c631558b6dce0c1a530d069daa0cf484ae9bcf9f",
    "CLAIM_SHA": "9156a704041ff8ff296021f6e7cd5d6a8476d268e80b56f875f522110555a1f5",
    "FISCAL_SHA": "a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121",
    "PID": 14423,
    "PIDS": {"daily": 14539, "month": 14563},
    "PHASE_SHA": {"daily": "49eb4bd9444807c625d923cbafe6889bd604bcd099b0820c99a8dde1b841cf17",
                  "month": "c171fc83592bddb3820cfdd27777697657dd92644d146074e27fae1ba70e9284"},
}
TERMINAL_SHA = "7c57606bff90e178beedc154456b7d4cb6af98f661d71c2e4ecb226af727ac20"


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
            ("managed_day07_month33_candidate", "managed_candidate"),
            ("{DAY: 61110, MONTH: 24034}", "{DAY: 63150, MONTH: 28304}"),
            ("{DAY_AXIS: [910, 54333654], MONTH_AXIS: [668, 19224333]}",
             "{DAY_AXIS: [911, 54396804], MONTH_AXIS: [669, 19252637]}"),
            ("{DAY_AXIS: [909, 54272544], MONTH_AXIS: [667, 19200299]}",
             "{DAY_AXIS: [910, 54333654], MONTH_AXIS: [668, 19224333]}"),
        ))
    if name == "adopt.py":
        return edit(text, (
            ("POST_REAL_DAILY07_2024_MONTH33_2019_AFTER_FISCAL140_AND_CROSS096_104",
             "POST_REAL_DAILY09_2024_MONTH36_2019_AFTER_FISCAL142_AND_CROSS112_120"),
            ("DAY07_MONTH33_FORMAL_ADOPTION_WIRING_ONLY", STATUS),
            ('"custody.py", "derive_adoption.py"}', '"custody.py", "baseline.py", "derive_adoption.py", "rehearse_private.py"}'),
            ("wave32_formal140", "wave33_formal142"), ("fiscal140", "fiscal142"), ("85144", "91454"),
            ("EXACT_PROJECTED_910_668_COUNTS_CHANGED", "EXACT_PROJECTED_911_669_COUNTS_CHANGED"),
        ))
    if name == "proof.py":
        return edit(text, (("DAILY_BUCKET_07_", "DAILY_BUCKET_09_"), ("MONTH33_REAL_", "MONTH36_REAL_")))
    if name == "custody.py":
        replacements = []
        for node in ast.parse(text).body:
            if isinstance(node, ast.Assign) and node.targets[0].id in PINS:
                replacements.append((ast.get_source_segment(text, node), f"{node.targets[0].id} = {PINS[node.targets[0].id]!r}"))
        if len(replacements) != len(PINS):
            raise ValueError("EXACT_PREVIOUS_PIN_SET_CHANGED")
        return edit(text, (*replacements,
            ("Day07/Month33", "Day09/Month36"),
            (OLD_JOB, JOB), ("DAY07_MONTH33", "DAY09_MONTH36"),
            ("fiscal140", "fiscal142"), ("FISCAL140", "FISCAL142"), ("wave32_handoff", "wave33_handoff"),
            ("CROSS096_AND_909_667", "CROSS112_AND_910_668"), ("NATIVE_DAY07", "NATIVE_DAY09"),
            ('values[3]["formal_three_books"] == stage["books"]',
             'values[3]["formal_three_books"] == stage["queue_baseline_books"]'),
            ("    native_ref = pin(terminal)", f"    native_ref = pinned(terminal, {TERMINAL_SHA!r})"),
            ('    business = read_pin(pair)["business"]',
             '    from baseline import check\n    check(CONTROL, WORK, refs["formal_three_books_before"], refs["fiscal142"])\n    business = read_pin(pair)["business"]'),
        ))
    if name == "rehearse_private.py":
        return edit(text, ((OLD_JOB, JOB), ("day07-month33-", "day09-month36-"),
                           ("_909_667", "_910_668"), ("DAY07_MONTH33", "DAY09_MONTH36"),
                           ('"shared_books_equal_during_rehearsal": end == snapshot, "production_lock_opened": False}',
                            '"shared_books_equal_during_rehearsal": end == snapshot, "production_lock_opened": False}')))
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
        raise ValueError("EXACT_DAY07_MONTH33_ADOPTION_RELEASE_DRIFT")
    baseline = json.loads((DONOR / "RELEASE.json").read_bytes())
    for name in FILES:
        before = DONOR / name
        expected = baseline["members"].get(name)
        if name == "rehearse_private.py":
            if pin(before)["sha256"] != REHEARSAL_SHA:
                raise ValueError("EXACT_PREVIOUS_PRIVATE_REHEARSAL_DRIFT")
        elif pin(before) != expected:
            raise ValueError("EXACT_ACCEPTED_DAY07_MONTH33_SOURCE_DRIFT:" + name)
        answer = transform(name, before.read_text())
        ast.parse(answer)
        create_exact(HERE / name, answer)
    release = {"status": STATUS, "pair": PAIR, "previous_accepted_release": anchor, "formal_credit": 0,
               "members": {name: pin(HERE / name) for name in (*FILES, "baseline.py", "derive_adoption.py")}}
    target = HERE / "RELEASE.json"
    create_exact(target, json.dumps(release, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(pin(target), ensure_ascii=False))


REHEARSAL_SHA = "1df37fe39d79d71c1cc795d671857a1a61f71934c03f33d1267792897c492aad"


if __name__ == "__main__":
    prepare()
