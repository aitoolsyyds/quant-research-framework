"""Small fixture for actual v2 child PID settlement. No scientific data."""
import json
import os
from pathlib import Path
import sys
from time import time_ns

from bundle import MOM, document, write

sys.path.insert(0,str(MOM.parent))
from check import native_proof


def main():
    action,name,witness,variant=sys.argv[1:]
    target,witness=Path(name),Path(witness)
    task=os.environ["PIPELINE_TASK_ID"]
    if action=="compute":
        _,witness_pin=document(witness)
        write(target,dict(origin="ARTIFICIAL",value=7,start_ns=time_ns(),pid=os.getpid(),
                          invocation=dict(pid=os.getppid() if variant=="wrong_pid" else os.getpid(),
                                          task_id=task,task_identity=os.environ["PIPELINE_TASK_IDENTITY"],
                                          input=witness_pin)))
        return
    value,artifact=document(target)
    reference,reference_pin=document(witness)
    native,receipt,task,identity=native_proof(value["invocation"],reference_pin)
    assert value["origin"]=="ARTIFICIAL" and value["value"]==reference["literal"]
    assert native["path"]!=str(target)
    def count(mode):
        return dict(mode=mode,checked=1,expected=1,differences=0)
    write(receipt,dict(schema_version=1,status="passed",complete=True,task_id=task,task_identity=identity,
       scope={"stage":"calculation_correctness_only","family":"FISCAL162" if task.startswith("fiscal") else "MONTHLY_MOM2",
              "efficacy_authorized":False,"origin":"ARTIFICIAL"},
       observed=dict(versions={"case":"synthetic_settled_pid"},pins=[native,artifact,reference_pin],
                     counts=dict(structure=count("full"),numeric=count("prespecified_sample"))),
       comparison={"mode":"exact","passed":True},limitations=["artificial behavior only"],artifacts=[artifact]))


if __name__=="__main__":
    main()
