"""Read-only gate for the first exact A92 recovery block and private launch template."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import readback as A

REPORT = HERE/"ACTUAL_CHECKPOINT_READBACK.json"
TARGET = "H1_03"


def check():
    p=A.R.pin(REPORT)
    data=A.R.checked(p)
    A.need(data["status"]=="EXACT_RETAINED_29_2012_A92_AND_B_PREFIX_VERIFIED_PRIVATE_ONLY"
           and data["scope"]==A.SCOPE and data["first_missing_block"]==TARGET
           and data["prefix_B"]["sample_keys_compared"]==610 and data["prefix_B"]["sample_keys_missing"]==854,
           "EXACT_DURABLE_ORIGINAL_PREFIX_REVIEW_REQUIRED")
    sys.path.insert(0,str(A.GC))
    original=A.load(A.GC/"run.py","_first_block_original_gc_metadata")
    node,_=original.job(A.SCOPE)
    owner=A.ownership(original,node)
    A.need(owner["real_original_A_exit"]==data["ownership"]["real_original_A_exit"]
           and owner["genuine_bucket_terminal"]==data["ownership"]["genuine_bucket_terminal"],
           "ORIGINAL_FAILED_A_OR_ROUTE_EVIDENCE_DRIFT")
    A.R.ALLOW_BODY.update(Path(ref["path"]) for ref in data["case"]["wire_verified_files"])
    exact=[*data["case"]["parts"].values(),*data["case"]["wire_verified_files"],
           data["case"]["scope_ref"],data["case"]["plan"],data["first_block_dispatch_candidate"]]
    A.need(all(A.R.pin(Path(ref["path"]))==ref for ref in exact),"ORIGINAL_A92_OR_CANDIDATE_BYTES_DRIFT")
    block=data["missing_parts"][TARGET]
    A.need(block["keys"]==1830 and len(block["windows"])==55,"FIRST_RECOVERY_BLOCK_READSET_DRIFT")
    spec=data["original_provenance"]["resource"]["compute"]
    # Compile the exact retained dispatcher without evaluating its run_phase.
    compile(Path(data["first_block_dispatch_candidate"]["path"]).read_bytes(),
            data["first_block_dispatch_candidate"]["path"],"exec")
    return {"status":"PRIVATE_RECOVERY_DISPATCH_TEMPLATE_ONLY","scope":A.SCOPE,"first_block":TARGET,
            "authorized_bounded_group_count_in_old_contract":len(block["windows"]),"expected_keys":block["keys"],
            "reader":p,"dispatch_source":data["first_block_dispatch_candidate"],
            "old_owner_release":owner["genuine_bucket_terminal"],"old_actual_failure":owner["real_original_A_exit"],
            "old_resources":spec,"next_needed":"CURRENT_ROOT_SCOPE_APPROVAL_AND_NO_COMPETING_PRODUCTION_INODE",
            "formal_credit":0,"production_lock_opened":False,"native_started":False}


if __name__=="__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and len(sys.argv)==1
    sys.addaudithook(A.offline)
    print(json.dumps(check(),ensure_ascii=False,indent=2))
