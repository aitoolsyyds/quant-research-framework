"""Native CLI smoke, future append/block invariance, and independent date rebase."""
from datetime import datetime,timedelta
from pathlib import Path
import argparse
import gzip
import json
import subprocess
import sys

import numpy as np
from common import HERE,doc,need,pin,save
from reference_input import rebase


def call(command,log):
    p=subprocess.run([sys.executable,"-B","-u",*map(str,command)],cwd=HERE,text=True,
                     stdout=subprocess.PIPE,stderr=subprocess.STDOUT,check=False)
    log.write_text(p.stdout)
    return p


def rebase_case():
    timestamp=lambda d: d+"T21:00:00+00:00"
    d=["2009-12-31","2010-01-04","2010-01-05","2010-01-06"]
    c=[dict(period_id=day,close_at=timestamp(day)) for day in d]
    annual=dict(native=np.asarray([4,7]),date=np.asarray(d[2:]),state=np.array([[2,1],[1,0]],dtype="uint8"))
    meta=dict(appointments=[dict(observation_session=d[i],decision_session=d[i+1],
                          qualification_asof_at=timestamp(d[i+1])) for i in (1,2)])
    seed=dict(native=np.asarray([7,4]),dates=np.asarray(d[:2]),state=np.array([[0,1],[2,1]],dtype="uint8"))
    proof=[dict(period=x,asof_at=timestamp(x),known_at=timestamp(x),complete=True,locator=x) for x in d[:2]]
    rs,o,p=rebase(c,d[:3],meta,annual,seed,proof)
    need(rs["state"].tolist()==[[1,0],[1,2],[2,1]] and o["state"].tolist()==[[2,1],[1,0]]
         and p[2]["locator"]=="C136_DECISION_ROW:0","delayed_output_and_own_reference_not_swapped")
    altered=[dict(x) for x in proof]
    altered[0]["known_at"]=timestamp(d[1])
    try:rebase(c,d[:3],meta,annual,seed,altered)
    except ValueError as e:need("bootstrap_own_rank_cutoff" in str(e),"wrong_late_proof_rejection")
    else:raise AssertionError("future_rank_clock_accepted")


def read_rows(where):
    return {(r["period"],r["native"],r["source_id"]):r for p in Path(where).glob("part*.gz")
            for r in map(json.loads,gzip.open(p,"rb"))}


def main():
    arg=argparse.ArgumentParser();arg.add_argument("out",type=Path);a=arg.parse_args()
    out=a.out;need(out.parent==HERE and out.resolve()==out,"new_owned_test_directory")
    out.mkdir()
    receipts=[]; checks=[]; actual=[]
    for scenario in ("baseline","future"):
        case_name=out.name+"_"+scenario
        args=[HERE/"fixture.py",case_name]+(["--future"] if scenario=="future" else [])
        p=call(args,out/f"{scenario}_build.log")
        need(p.returncode==0,p.stdout)
        case=json.loads(p.stdout)
        case_ref=save(out/f"{scenario}_case.json",case);actual.append(case)
        for phase in ("prepare","compute","check"):
            q=[HERE/"run.py",phase,case["request"]["path"],case["request"]["sha256"],case["shared"],case["output"]]
            if phase=="check":
                q=[HERE/"check.py",case_ref["path"],out/f"{scenario}_check.json"]
            p=call(q,out/f"{scenario}_{phase}.log")
            need(p.returncode==0,(phase,p.stdout))
            receipts.append(dict(scenario=scenario,phase=phase,exit=p.returncode,log=pin(out/f"{scenario}_{phase}.log")))
        r=doc(pin(out/f"{scenario}_check.json"))
        need(r["full_keys"]==182 and r["independent_samples"]==9 and r["differences"]==0,"literal_and_full_grid_counts")
        checks.append(scenario+"_full_grid_and_literals")
    need(read_rows(actual[0]["output"])==read_rows(actual[1]["output"]),"future_append_or_block_size_changes_earlier_results")
    checks.append("future_append_and_endpoint_partition_invariance")
    rebase_case()
    checks.append("C136_decision_row_rebase_and_late_reference_rejection")
    base=actual[0]
    p=call([HERE/"run.py","prepare",base["request"]["path"],"f"*64,
            str(Path(base["shared"]).with_name("bad")),str(Path(base["output"]).with_name("bad"))],out/"bounded_bad_pin.log")
    need(p.returncode!=0 and "request_sha" in p.stdout,"scope_digest_negative")
    checks.append("wrong_request_digest_rejected")
    pinref=save(out/"result.json",dict(status="PASS_ARTIFICIAL_PREPARE_COMPUTE_CHECK",checks=checks,
         receipts=receipts,formal_runs=0,raw_market_reads=0,effects=False))
    print(json.dumps(pinref,ensure_ascii=False))


if __name__=="__main__":
    main()
