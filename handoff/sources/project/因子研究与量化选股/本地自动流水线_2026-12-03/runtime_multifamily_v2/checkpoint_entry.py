"""Bound v2 entry for the first recoverable Mom2 and fiscal pair."""
import argparse
import errno
from pathlib import Path
import sys

from upstream import FISCAL_PERIODS,FISCAL_TASK,HERE,MOM_TASK,OUT,STATE,adapters,need


def mom(phase,out):
    need(out==OUT/MOM_TASK and out.resolve()==out,"V2_ATOMIC_MOM2_OUTPUT")
    _,adapter=adapters("mom")
    adapter.OUTPUT=out
    saved=sys.argv
    try:
        sys.argv=[adapter.__file__,phase,str(out)]
        return adapter.main()
    finally:
        sys.argv=saved


def fiscal(phase,out,policy,sha):
    need(out==OUT/FISCAL_TASK and out.resolve()==out and policy==HERE/"fiscal_cp_policy.json",
         "V2_FISCAL_POLICY_AND_OWNED_OUTPUT")
    ck,adapter=adapters("fiscal")
    env=ck.scheduler_env(phase,STATE,FISCAL_TASK)
    need(env["task"]==FISCAL_TASK,"EXACT_NEW_FISCAL_TASK_ID")
    policy_ref,values=adapter.config(policy,sha,execution=True)
    inputs=adapter.bind(values,FISCAL_PERIODS,env,policy_ref)
    try:
        if phase=="compute":
            adapter.compute(out,env,*inputs)
        else:
            try:
                adapter.check(out,env,values,*inputs)
            except OSError as error:
                if error.errno not in adapter.TRANSIENT or env["receipt"].exists():
                    raise
                adapter.check(out,env,values,*inputs)
    except OSError as error:
        if phase=="compute" and error.errno in adapter.TRANSIENT:
            print(f"RETRYABLE_LOCAL_FISCAL_IO {error}",file=sys.stderr,flush=True)
            return 75
        raise
    return 0


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("family",choices=("mom","fiscal"))
    p.add_argument("phase",choices=("compute","check"))
    p.add_argument("output",type=Path)
    p.add_argument("policy",type=Path,nargs="?")
    p.add_argument("sha256",nargs="?")
    a=p.parse_args()
    need(sys.flags.optimize==0,"EXACT_DEBUG_ASSERTIONS_ENABLED")
    if a.family=="mom":
        need(a.policy is None and a.sha256 is None,"MOM2_USES_FROZEN_201001_HANDOFF")
        raise SystemExit(mom(a.phase,a.output))
    raise SystemExit(fiscal(a.phase,a.output,a.policy,a.sha256))
