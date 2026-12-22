"""Verify actually present terminal receipts without creating a controller order."""
import json
import os
from pathlib import Path
import sys

import queue_predecessors as queue
import run_pair as r


def read_only_boundary(event,args):
    if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    target=Path(os.fsdecode(args[0])).resolve()
    assert target!=r.A.HEAVY,"PREDECESSOR_PREFLIGHT_MUST_NOT_OPEN_HEAVY_LOCK"
    if args[2] & (os.O_CREAT|os.O_RDWR|os.O_WRONLY|os.O_TRUNC|os.O_APPEND):
        assert target.is_relative_to(r.HOME),"PREDECESSOR_PREFLIGHT_WRITE_OUTSIDE_WAVE17"


def main():
    sys.addaudithook(read_only_boundary)
    a=r.A
    stage=a.read(r.STAGING)
    seed=queue.binding(r,stage["queue_binding"])
    paths=queue.EXPECTED_CROSS|{"cross_parent_wait":queue.CROSS_BOARD/"WAIT.json"}
    missing=[str(path) for path in paths.values() if not path.is_file()]
    if missing:
        print(json.dumps({"status":"WAIT_FOR_ACTUAL_CROSS26_NATIVE_RELEASE","missing":missing,
                          "production_lock_opened":False},ensure_ascii=False))
        raise SystemExit(75)
    refs={name:a.pin(path) for name,path in paths.items()}
    slot=a.read(a.checked(refs["cross_slot"]))
    check_time=a.now()
    proof=queue.complete(r,seed,refs|{"issuer_chat":slot["issuer_chat"],"start_at":check_time})
    assert proof is not None
    out=r.HOME/"CROSS26_TERMINAL_READBACK.json"
    a.save(out,{"status":"PASS_ACTUAL_PREDECESSOR_TERMINALS_NO_ORDER_ISSUED","at":check_time,
                "scope":r.SCOPE,"staging":a.pin(r.STAGING),"queue_gate":stage["queue_gate"],
                "terminal_source_pins":refs,"cross_and_joint":proof,
                "still_requires_controller_order":True,"production_lock_opened":False,"production_started":False})
    print(json.dumps(a.pin(out),ensure_ascii=False))


if __name__=="__main__":
    main()
