"""Rebind the previously accepted original pair transaction to Day06/Month31."""
import ast
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[2] / ("next_after_day907_month665_candidate/managed_candidate/"
                          "controller_wiring_recovery_candidate/adoption_candidate")
DONOR_RELEASE = "dd3426f4f07b86f26a586ecf85fbe9d35df290589eb5dd0a0d768739b70a4189"
FILES = ("adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py")


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def edit(text, old, new, count=1):
    if text.count(old) != count:
        raise ValueError("EXACT_ADOPTION_SOURCE_SITE_REQUIRED:" + old)
    return text.replace(old, new)


def transform(name, text):
    if name == "transaction.py":
        for old, new in (("59868, MONTH: 26169", "57936, MONTH: 27206"),
                         ("[908, 54214608], MONTH_AXIS: [666, 19173093]",
                          "[909, 54272544], MONTH_AXIS: [667, 19200299]"),
                         ("[907, 54154740], MONTH_AXIS: [665, 19146924]",
                          "[908, 54214608], MONTH_AXIS: [666, 19173093]")):
            text = edit(text, old, new)
    if name == "adopt.py":
        for old, new, count in (
            ("from fiscal_gate import CONTROL, Pending, timestamp, zero",
             "from fiscal_gate import Pending, timestamp, zero\nfrom custody import CONTROL", 1),
            ("POST_REAL_DAILY05_2024_MONTH29_2019_RETRY002_AFTER_FISCAL136_AND_CROSS064_072",
             "POST_REAL_DAILY06_2024_MONTH31_2019_AFTER_FISCAL138_AND_CROSS080_088", 1),
            ('"recovery_custody.py", "build_adoption.py"', '"custody.py", "derive_adoption.py"', 1),
            ("RETRY002_FORMAL_ADOPTION_WIRING_ONLY", "DAY06_MONTH31_FORMAL_ADOPTION_WIRING_ONLY", 1),
            ("wave30_formal136", "wave31_formal138", 2),
            ("fiscal136", "fiscal138", 4),
            ("86037", "85142", 2),
            ("EXACT_PROJECTED_908_666_COUNTS_CHANGED", "EXACT_PROJECTED_909_667_COUNTS_CHANGED", 1),
        ):
            text = edit(text, old, new, count)
    if name == "proof.py":
        first = text.index("META = ")
        last = text.index("@contextmanager\ndef guard", first)
        text = text[:first] + text[last:]
        text = edit(text, "from recovery_custody import historical_fiscal",
                    "from custody import actual\nfrom contract import preview_inputs")
        text = edit(text, "DAILY_BUCKET_05_NATIVE_MEMBERSHIP_REQUIRED", "DAILY_BUCKET_06_NATIVE_MEMBERSHIP_REQUIRED")
        text = edit(text, '''    staged = R.exact(pin(META), META)
    need(pin(META)["sha256"] == META_SHA and staged["pair"] == PAIR, "ORIGINAL_PAIR_METADATA_RELEASE_CHANGED")
    controlled = read_pin(read_pin(staged["monthly"])["control"])''',
                    '''    _, _, approved_month, _ = preview_inputs()
    controlled = read_pin(approved_month["control"])''')
        text = edit(text, '''    sealed = R.exact(pin(META), META)
    approved_daily = read_pin(sealed["daily"])
    approved_month = read_pin(sealed["monthly"])''',
                    '''    _, approved_daily, approved_month, _ = preview_inputs()''')
        text = edit(text, 'b in original_year["B_payloads"] and pin(META)["sha256"] == META_SHA',
                    'b in original_year["B_payloads"]')
        text = edit(text, "MONTH29_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT", "MONTH31_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT")
    return text


if __name__ == "__main__":
    anchor = DONOR / "RELEASE.json"
    need = lambda ok, name: None if ok else (_ for _ in ()).throw(ValueError(name))
    need(pin(anchor)["sha256"] == DONOR_RELEASE, "ACCEPTED_DAY05_MONTH29_RELEASE_DRIFT")
    members = json.loads(anchor.read_bytes())["members"]
    for name in FILES:
        donor = DONOR / name
        need(pin(donor) == members[name], "EXACT_ACCEPTED_SOURCE_REQUIRED:" + name)
        text = transform(name, donor.read_text())
        ast.parse(text)
        target = HERE / name
        if target.exists():
            need(target.read_text() == text, "PRESERVE_EXISTING_DERIVED_SOURCE:" + name)
        else:
            with target.open("x") as f:
                f.write(text)
    members = {name: pin(HERE / name) for name in (*FILES, "custody.py", "derive_adoption.py")}
    sealed = HERE / "RELEASE.json"
    body = {"status": "DAY06_MONTH31_FORMAL_ADOPTION_WIRING_ONLY", "pair": ["other39-daily6.06.2024", "month61.31.2019"],
            "previous_accepted_release": pin(anchor), "members": members, "formal_credit": 0}
    if sealed.exists():
        need(json.loads(sealed.read_bytes()) == body, "PRESERVE_EXISTING_ADOPTION_RELEASE")
    else:
        with sealed.open("x") as f:
            json.dump(body, f, ensure_ascii=False, indent=2)
            f.write("\n")
