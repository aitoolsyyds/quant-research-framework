"""Exercise the real producer/check CLI over small artificial Parquet carriers."""
import argparse
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys

from support import HERE,STAGE,need,pin,save


def stage(label,args,out):
    r=subprocess.run([sys.executable,"-B","-u",*map(str,args)],cwd=HERE,encoding="utf-8",
                     stdout=subprocess.PIPE,stderr=subprocess.STDOUT,check=False)
    path=out/(label+".log")
    with path.open("x") as f:f.write(r.stdout)
    return r,pin(path)


def rows(out,strip_identity):
    result={}
    for f in sorted(Path(out).glob("native=*.jsonl.gz")):
        with gzip.open(f,"rt") as g:
            for line in g:
                r=json.loads(line)
                k=(r["period_id"],r["native_security_id"],r["source_id"])
                if strip_identity:
                    r.pop("input_manifest_sha256")
                    for d in r["dependencies"]:
                        loc=d["locator"]
                        if isinstance(loc,list) and loc[0]=="NO_OBSERVATION_IN_ACCEPTED_CENSUS":
                            d["locator"]=loc[:-1]
                result[k]=r
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("out",type=Path)
    args=p.parse_args()
    out=args.out
    need(out.resolve()==out and out.parent==HERE,"test_owned_root")
    out.mkdir()
    runs=[]
    checks=[]
    baseline=None
    for scenario in ("baseline","future_append"):
        name=args.out.name+"_"+scenario
        build_cmd=[HERE/"fixture.py",name]
        if scenario=="future_append":build_cmd.append("--append-future")
        setup,setup_log=stage(name+"_build",build_cmd,out)
        need(setup.returncode==0,(name,setup.stdout))
        case=json.loads(setup.stdout)
        if baseline is None:baseline=case
        q=case["request"];oracle=case["expected"];result=case["output"]
        c1,p1=stage(name+"_compute",[HERE/"run.py",q["path"],q["sha256"],result],out)
        need(c1.returncode==0,(name,c1.stdout))
        cr=out/(name+"_check.json")
        c2,p2=stage(name+"_check",[HERE/"check.py",q["path"],q["sha256"],oracle["path"],oracle["sha256"],result,cr],out)
        need(c2.returncode==0,(name,c2.stdout))
        check=json.loads(cr.read_bytes())
        calc=json.loads((Path(result)/"RESULT_READY.json").read_bytes())
        need(calc["origin"]==check["scope"]["origin"]=="ARTIFICIAL" and calc["keys"]==36
             and check["observed"]["counts"]["numeric"]["checked"]==12,"literal_and_axis_counts")
        runs.append(dict(name=name,compute_exit=c1.returncode,check_exit=c2.returncode,
                         compute_pid=calc["pid"],fixture_log=setup_log,compute_log=p1,check_log=p2,
                         receipt=pin(cr),output=result))
        checks.append(name+"_full_structure_and_independent_samples")
    a,b=[rows(x["output"],True) for x in runs]
    need(a==b,"future_bar_changes_earlier_rows")
    checks.append("future_appended_quotes_do_not_change_prior_values_state_or_used_locators")
    case=baseline
    q=case["request"]
    r,f=stage("blocked_wrong_hash",[HERE/"run.py",q["path"],"0"*64,HERE/"outputs/rejected_hash"],out)
    need(r.returncode!=0 and "exact_request_digest" in r.stdout,"bad_hash_rejected_early")
    checks.append("bad_request_hash_rejected_before_payload")
    r,dup=stage("blocked_existing_output",[HERE/"run.py",q["path"],q["sha256"],case["output"]],out)
    need(r.returncode!=0 and "owned_new_run_location" in r.stdout,"duplicate_output_rejected")
    checks.append("existing_output_preserved")
    real=save(out/"rejected_unadopted_real.json",dict(schema_version=1,stage=STAGE,efficacy_authorized=False,
            origin="REAL",mode="prepared_real",execution_enabled=False,output=str(HERE/"outputs/rejected_real")))
    r,proof=stage("blocked_unadopted_real",[HERE/"run.py",real["path"],real["sha256"],HERE/"outputs/rejected_real"],out)
    need(r.returncode!=0 and "real_execution_not_adopted" in r.stdout
         and not (HERE/"outputs/rejected_real").exists(),"formal_attempt_must_not_start")
    checks.append("new_real_calculation_and_source_open_refused")
    early=save(out/"rejected_effects_stage.json",dict(schema_version=1,stage=STAGE,efficacy_authorized=True,
            origin="ARTIFICIAL",mode="synthetic",execution_enabled=False,output=str(HERE/"outputs/rejected_effects")))
    r,st=stage("blocked_effects",[HERE/"run.py",early["path"],early["sha256"],HERE/"outputs/rejected_effects"],out)
    need(r.returncode!=0 and "calculation_only" in r.stdout and not (HERE/"outputs/rejected_effects").exists(),"effect_stage_boundary")
    checks.append("efficacy_true_rejected")
    report=save(out/"result.json",dict(status="PASS_ARTIFICIAL_PRODUCER_AND_INDEPENDENT_CHECK",pid=os.getpid(),
             checks=checks,runs=runs,negative_logs=[f,dup,proof,st],formal_quote_reads=0,effects=False))
    print(json.dumps(dict(report=report,checks=len(checks),sources=6,real_calls=0),ensure_ascii=False))


if __name__=="__main__":
    main()
