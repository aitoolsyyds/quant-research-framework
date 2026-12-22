"""Exercise the fresh-lane receipt contract on the sealed check-only output."""
import os
import sys

from common import *
from entry import FIXTURE, SLICE_EXPECTED, candidate_sample, write_checker_receipt

sys.path.insert(0,str(INSTALLED/"scheduler_v2"))
from pipeline import checked_receipt


def main():
    req=read(REQUEST)
    prereg=read(SLICE_EXPECTED)
    need(prereg["before_any_native_candidate_production"] and len(prereg["rows"])==4,"PREREGISTERED_SLICE")
    # This is a receipt-schema rehearsal, confined to a scored and sealed fixture.
    counts=dict(structure=dict(mode="full",checked=79632,expected=79632,differences=0),
                numeric=candidate_sample(req,FIXTURE))
    need(counts["numeric"]==dict(mode="prespecified_sample",checked=4,expected=4,differences=0),
         "FOUR_CANDIDATE_VALUES_IN_SEALED_FIXTURE")
    task="synthetic_native_receipt_contract"
    identity=digest(dict(probe=task,request=pin(REQUEST),artifact=pin(FIXTURE/"READY.json")))
    node=dict(identity=identity,task=dict(id=task,family="PRICE265",resume_policy="fresh_only",outputs=[str(FIXTURE)]),
              work_resource=dict(output_bytes=256<<20))
    os.environ["PIPELINE_TASK_IDENTITY"]=identity
    receipt=HERE/"CHECK_RECEIPT_REHEARSAL_FIXTURE.json"
    write_checker_receipt(receipt,task,FIXTURE,counts)
    accepted=checked_receipt(receipt,node)
    artifact=write(HERE/"CHECK_RECEIPT_REHEARSAL.json",dict(status="INSTALLED_FRESH_RECEIPT_CONTRACT_ACCEPTED_SEALED_FIXTURE",
        candidate_values_verified=counts["numeric"],fixture_scope=79632,receipt=pin(receipt),validator_identity=accepted,
        no_native_production=True,new_formal_keys=0,command=list(sys.orig_argv)))
    print(raw_bytes(artifact).decode())


if __name__=="__main__":
    main()
