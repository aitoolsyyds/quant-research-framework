"""Exercise the actual original serialized supervisor on bounded private workers."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import ModuleType
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import managed as M

PRIOR_PRIVATE = HERE.with_name("wave17_2017_00_after_daily_month_candidate") / "managed_first_segment_candidate/verify_private.py"
PIN = "fe98fe939be6c037cd20158f824b7c4c195e990151d29f1b73cf4ae34eefeed1"


def original_fixtures():
    code = PRIOR_PRIVATE.read_bytes()
    assert sha256(code).hexdigest() == PIN
    raw = code.decode().replace("[0, 8]", "[32, 40]").replace("16484", "16224")
    raw = raw.replace('sample_keys"]) == 46', 'sample_keys"]) == 13')
    raw = raw.replace(
        '    q = A.save(bad / "QUEUE.json", queue | {"jobs": [original_job, *queue["jobs"][1:]]})',
        '    previous = []\n'
        '    for old in queue["jobs"][:2]:\n'
        '        home = bad / old["id"]\n'
        '        home.mkdir()\n'
        '        A.save(home / "COMPLETED.json", {"validated_group":{"fixture":old["id"]}})\n'
        '        previous.append(old | {"directory":str(home)})\n'
        '    q = A.save(bad / "QUEUE.json", queue | {"jobs": [*previous, original_job]})')
    raw = raw.replace('make_validation=must_never_make_b)', 'make_validation=must_never_make_b, '
                      'validated_job=lambda q, job, proof: E.need(job["id"] in {"000_008","016_024"} '
                      'and proof == {"fixture":job["id"]}, "BOTH_PREFIXES_MUST_BE_REVALIDATED"))')
    scope = ModuleType("_cross26_original_032_040_private_supervision")
    scope.__file__ = str(PRIOR_PRIVATE)
    exec(compile(raw,str(PRIOR_PRIVATE),"exec"),vars(scope))
    return scope


def verify_stage(fixture, live, root):
    offer = deepcopy(live)
    owner = root / "future-owner"
    private = {"path":str(root/"fixture-private"),"device":17,"inode":10}
    offer["status"] = M.READY
    offer["production_inode_metadata"] = private
    offer["native_template"]["future_owner"] = str(owner)
    offer["month29_priority_predecessors"] = {"status":"ORIGINAL_WAVE28_MONTH29_AND_BOTH_CROSS_RELEASES_VERIFIED",
        "refs":{"same_inode_release":{"private_month_fixture":True}},"actual_formal_wait":{"fixture":True},
        "original_AB":{"fixture":True},"released_at":"2026-12-08T22:59:00+00:00",
        "formal_at":"2026-12-08T22:59:01+00:00","observed_open_pids":[]}
    held = deepcopy(offer)
    held["status"] = held["month29_priority_predecessors"]["status"] = "WAIT_OTHER_PRODUCTION_INODE_OPENERS"
    held["month29_priority_predecessors"]["observed_open_pids"] = [M.os.getpid()]
    with patch.multiple(M.P,FUTURE_OWNER=owner,ACTIVE_JOURNAL=root/"absent"), patch.object(M.M,"lock_identity",return_value=private):
        assert M.stage_fields(offer) == M.stage_fields(held,held=True)
        assert M.stage_fields(offer)["predecessors"]["refs"]["same_inode_release"] == {"private_month_fixture":True}
        missing = fixture.refuses(lambda:M.stage_fields(live),"WAIT_FOR_REAL_WAVE28_MONTH29_AND_RELEASE")
        held["month29_priority_predecessors"]["observed_open_pids"].append(M.os.getpid()+1)
        competing = fixture.refuses(lambda:M.stage_fields(held,held=True),"EXCLUSIVE_SELF_DESCRIPTOR")
    return {"same_fields_after_exclusive_private_descriptor":True,"no_monthly_custody_refused":missing,
            "competing_descriptor_refused":competing}


def main():
    fixture = original_fixtures()
    root = Path(mkdtemp(prefix="private-native-032-040-",dir=HERE)).resolve()
    actual = json.loads((HERE/"ACTUAL_PREFLIGHT.json").read_bytes())
    fixture.fence(root)
    test = fixture.fixture(root,M.original_reader())
    gate = verify_stage(fixture,actual,root)
    return {"status":"PRIVATE_ACTUAL_ORIGINAL_A_NONZERO_NO_B_AND_CONTROL_PASSED","scope":M.SCOPE,"segment":M.SEGMENT,
            "isolated_root":str(root),"native":test,"custody":gate,"production_lock_opened":False,
            "production_started":False,"formal_bucket_credit":0}


if __name__ == "__main__":
    print(json.dumps(main(),ensure_ascii=False,indent=2))
