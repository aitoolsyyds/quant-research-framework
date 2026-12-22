"""Use the exact last accepted joint post and physical review with retry002's real custody."""
from hashlib import sha256
import ast
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parents[3]
PRIOR = MONTHLY / "after_day906_month664_original_queue_candidate/managed_wiring/adoption_candidate"
ORIGINAL = MONTHLY / "daily_month_next_after_cross032_040_candidate/adoption_candidate"
DONOR_SHA = "4651e30790c7876bce5a6130de839663a41015885dd3ff94ef6d0436bf423cc7"
SOURCE = {"adopt.py": "56001656d6c37a239ed4429090b792669b645b75e73256d36108c041551aebce",
          "proof.py": "9cc80a5ae04239f53021ca09553f92c202d66d7032c4d4d0c53b3b0bcdfef62a",
          "transaction.py": "cf7ff2765bd1c27fe3bbbc4c144e89289babc541d4a3a3a895d418a419daccb6",
          "native_identity_readonly.py": "9f415261d2f5625e452145e0fad9abe36ed29cf7084b4906f8582314840f59a2"}
NATIVE_TERMINAL = "60e02c00d2b5bb4317f7620d7747e1197e439d372a55d27f9f66160ee367785b"
FISCAL_GATE = "8366a0e4a1d6a4e2ddfc229fb1a9d8339ebeb5ea3d6b1396ce9c50beaf081a48"
PAIR_INPUTS = "b6f284efacad05e08bf02462bb510e04dd246b98a0ceea3dd1cdbb32cfd095a3"
RECOVERY_RELEASE = "982c777cdd37590bb4bc0d8dcd4b70856ffcc835d063a576283d352519271e8b"
JOB = "day05-month29-after-cross064-072-retry002"


def checked(path, expected):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != expected:
        raise ValueError("ORIGINAL_FORMAL_DONOR_DRIFT:" + str(path))
    return raw.decode()


def replace(text, old, new, count=1):
    if text.count(old) != count:
        raise ValueError("EXACT_ADOPTION_REBIND_SITE_CHANGED:" + old)
    return text.replace(old, new)


def sources():
    release = json.loads(checked(PRIOR / "RELEASE.json", DONOR_SHA))
    for name, ref in release["members"].items():
        checked(PRIOR / name, ref["sha256"])
    scripts = {name: checked(ORIGINAL / name, digest) for name, digest in SOURCE.items()}

    txn = scripts["transaction.py"]
    for old, new in (
        ('HERE.parent / "managed_pair_candidate"', 'HERE.parent'),
        ('{DAY: 62856, MONTH: 27999}', '{DAY: 59868, MONTH: 26169}'),
        ('BEFORE = {DAY_AXIS: [905, 54030066], MONTH_AXIS: [663, 19093915]}',
         'BEFORE = {DAY_AXIS: [907, 54154740], MONTH_AXIS: [665, 19146924]}'),
        ('AFTER = {DAY_AXIS: [906, 54092922], MONTH_AXIS: [664, 19121914]}',
         'AFTER = {DAY_AXIS: [908, 54214608], MONTH_AXIS: [666, 19173093]}'),
    ):
        txn = replace(txn, old, new)

    proof = scripts["proof.py"]
    for old, new, count in (
        ('F.LANES / "monthly/after_day905_month663_original_queue_readback/HANDOFF.json"',
         'NATIVE_HOME / "PAIR_INPUTS.json"', 1),
        ('6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea', PAIR_INPUTS, 1),
        ('import release as R', 'import release as R\nfrom recovery_custody import historical_fiscal', 1),
        ('''    live = F.custody(historical=True)
    need(live["shared_lock"]==lock and live["fiscal"]["final"]==formal,"EXACT_FISCAL132_AND_CROSS032_040_HISTORICAL_CHAIN")
    sealed = F.fiscal_gate(lock,formal,sealed=True)
    need(F.handoff(live)==sealed,"EXACT_DAY03_MONTH36_SEALED_FORMAL_CUSTODY_CHANGED")
    return sealed''', '''    return historical_fiscal(lock, formal)''', 1),
        ('    job = open_job(name)', f'''    need(name == "{JOB}", "ONLY_EXACT_RETRY002_NATIVE_JOB")
    need(pin(NATIVE_HOME / "RECOVERY_RELEASE.json")["sha256"] == "{RECOVERY_RELEASE}",
         "ORIGINAL_RETRY002_CONTROLLER_RELEASE_CHANGED")
    job = open_job(name)''', 1),
        ('    receipt = pin(want)', f'''    receipt = pin(want)
    need(receipt["sha256"] == "{NATIVE_TERMINAL}", "ORIGINAL_RETRY002_TERMINAL_CHANGED")''', 1),
        ('WAITING_FOR_ACTUAL_DAY03_MONTH36_PARENT_WAIT', 'WAITING_FOR_ACTUAL_RETRY002_PARENT_WAIT', 1),
        ('ACTUAL_PAIR_DAY03_MONTH36_RELEASED', 'ACTUAL_PAIR_DAY05_MONTH29_RELEASED', 1),
        ('fiscal132', 'fiscal136', 2),
        ('EXACT_PREVIOUS_ACTUAL_PAIR_AND_905_663_BOOK_BASELINE_REQUIRED',
         'EXACT_PREVIOUS_ACTUAL_PAIR_AND_907_665_BOOK_BASELINE_REQUIRED', 1),
        ('DAILY_BUCKET_03_NATIVE_MEMBERSHIP_REQUIRED', 'DAILY_BUCKET_05_NATIVE_MEMBERSHIP_REQUIRED', 1),
        ('staged["actual_preflights"]["monthly"]', 'staged["monthly"]', 1),
        ('sealed["actual_preflights"]["daily"]', 'sealed["daily"]', 1),
        ('sealed["actual_preflights"]["monthly"]', 'sealed["monthly"]', 1),
        ('MONTH33_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT', 'MONTH29_REAL_FIXED_KEY_OR_B_SCOPE_DRIFT', 1),
    ):
        proof = replace(proof, old, new, count)

    adopt = scripts["adopt.py"]
    identity = sha256(scripts["native_identity_readonly.py"].encode()).hexdigest()
    for old, new, count in (
        ("POST_REAL_DAILY03_2024_MONTH36_2018_AFTER_FISCAL132_AND_CROSS032_040",
         "POST_REAL_DAILY05_2024_MONTH29_2019_RETRY002_AFTER_FISCAL136_AND_CROSS064_072", 1),
        ("EXACT_PROJECTED_905_663_COUNTS_CHANGED", "EXACT_PROJECTED_908_666_COUNTS_CHANGED", 1),
        ("wave27_formal130", "wave30_formal136", 2), ("fiscal132", "fiscal136", 4),
        ("90855", "86037", 2),
        ("9f415261d2f5625e452145e0fad9abe36ed29cf7084b4906f8582314840f59a2", identity, 1),
        ('"formal_output": str(OUT), "physical_review_source": pin(PINNED_REVIEW), "evidence": evidence}',
         '"formal_output": str(OUT), "physical_review_source": pin(PINNED_REVIEW), "adoption_release": adoption_release(), "evidence": evidence}', 1),
        ('def plan(name):', '''def adoption_release():
    root = HERE / "RELEASE.json"
    ref = pin(root)
    release = read_pin(ref)
    members = {"adopt.py", "proof.py", "transaction.py", "native_identity_readonly.py",
               "recovery_custody.py", "build_adoption.py"}
    need(release["status"] == "RETRY002_FORMAL_ADOPTION_WIRING_ONLY" and release["pair"] == PAIR
         and set(release["members"]) == members, "EXACT_RETRY002_FORMAL_ADOPTION_RELEASE_REQUIRED")
    need(all(pin(HERE / name) == item for name, item in release["members"].items()),
         "RETRY002_FORMAL_ADOPTION_RELEASE_SOURCE_CHANGED")
    return ref


def plan(name):''', 1),
    ):
        adopt = replace(adopt, old, new, count)

    custody = checked(PRIOR / "recovery_custody.py", release["members"]["recovery_custody.py"]["sha256"])
    custody = replace(custody, 'from reuse import pinned\n', '')
    custody = replace(custody, 'GATE_SHA = "c7aa9639852d797fb80e6a5859a9bd7612fd756f60af3f5d393e125480b6e185"',
                      f'GATE_SHA = "{FISCAL_GATE}"')
    custody = replace(custody, 'pinned(HERE / "fiscal_gate.py", GATE_SHA)',
                      'T.original_source(HERE / "fiscal_gate.py", GATE_SHA)')
    custody = custody.replace("DAY04_MONTH43", "RETRY002_DAY05_MONTH29").replace("FISCAL134_AND_CROSS048_056", "FISCAL136_AND_CROSS064_072")
    return scripts | {"adopt.py": adopt, "proof.py": proof, "transaction.py": txn, "recovery_custody.py": custody}


if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__):
        raise ValueError("ORIGINAL_ISOLATED_ADOPTION_SOURCE_BUILD_REQUIRED")
    for name, source in sources().items():
        ast.parse(source, filename=name)
        target = HERE / name
        if target.exists() and target.read_text() != source:
            raise ValueError("PRESERVE_CURRENT_DIFFERENT_ADOPTION_SOURCE:" + name)
        if not target.exists():
            with target.open("x") as out:
                out.write(source)
