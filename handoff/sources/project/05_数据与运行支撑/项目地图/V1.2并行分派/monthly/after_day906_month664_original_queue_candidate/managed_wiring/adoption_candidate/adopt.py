"""Use the last accepted adoption entry with the exact day04/month43 custody."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from reuse import HERE as OWNER, bind

def adoption_release():
    from contract import PAIR, need, pin, read_pin
    root = OWNER / "RELEASE.json"
    ref = pin(root)
    release = read_pin(ref)
    exact = {"adopt.py", "proof.py", "transaction.py", "recovery_custody.py", "reuse.py", "native_identity_readonly.py"}
    need(release["status"] == "DAY04_MONTH43_FORMAL_ADOPTION_WIRING_ONLY"
         and release["scope"] == PAIR and set(release["members"]) == exact,
         "EXACT_FORMAL_ADOPTION_RELEASE_REQUIRED")
    for name in exact:
        path = OWNER / name
        need(path.resolve() == path and pin(path) == release["members"][name], "FORMAL_ADOPTION_RELEASE_SOURCE_CHANGED:" + name)
    return ref


IDENTITY_SHA = "0fb25d7352fda5135c6668e302cabe150a8cc08709b1e7160ca9379d82631548"
bind(globals(), "adopt.py", (
    ("POST_REAL_DAILY03_2024_MONTH36_2018_AFTER_FISCAL132_AND_CROSS032_040",
     "POST_REAL_DAILY04_2024_MONTH43_2018_AFTER_FISCAL134_AND_CROSS048_056", 1),
    ("EXACT_PROJECTED_905_663_COUNTS_CHANGED", "EXACT_PROJECTED_907_665_COUNTS_CHANGED", 1),
    ("wave27_formal130", "wave29_formal134", 2),
    ("fiscal132", "fiscal134", 4),
    ("90855", "86828", 2),
    ('"formal_output": str(OUT), "physical_review_source": pin(PINNED_REVIEW), "evidence": evidence}',
     '"formal_output": str(OUT), "physical_review_source": pin(PINNED_REVIEW), "adoption_release": adoption_release(), "evidence": evidence}', 1),
    ("9f415261d2f5625e452145e0fad9abe36ed29cf7084b4906f8582314840f59a2", IDENTITY_SHA, 1),
))
