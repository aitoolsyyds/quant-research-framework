"""Connect the exact independently verified owned B101 artifact to frozen A92/B108."""
import argparse
import ast
from pathlib import Path

from common import (ADOPTION_PATH,HOME,MIB,ORACLE,ORACLE_HOME,PIPE,PROOF_STATUS,SCOPE,WAVE,
                    bound,doc,module,need,read,sources)
import annual as original


def actual_oracle_pins(proof):
    delivery=bound(proof["oracle"])
    return dict(expected_ready=delivery["ready"],
                input_acceptance=delivery["stages"]["input"]["receipt"],
                oracle_scope=delivery["oracle_execution_binding"])


def owned_context(check, pin):
    """Retain the checked body. Narrow its two entry guards to this owned evidence."""
    actual,raw=read(Path(pin["path"]))
    need(actual==pin,"FROZEN_GENERIC_CHECKER")
    tree=ast.parse(raw)
    node,=(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="expected_context")
    source=ast.get_source_segment(raw.decode(),node)
    for old,new in (("home.is_relative_to(B101)","home == FIRST_ORACLE_HOME"),
                    ('"RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE"',"FIRST_ORACLE_STATUS")):
        need(source.count(old)==1,"EXACT_ORACLE_ENTRY_GUARD")
        source=source.replace(old,new)
    check.FIRST_ORACLE_HOME=ORACLE_HOME
    check.FIRST_ORACLE_STATUS=PROOF_STATUS
    exec(compile(source,str(pin["path"])+":exact_owned_bucket14_context","exec"),vars(check))
    return check.expected_context


def bind_annual(settings,inventory,row):
    need((row["bucket"],row["year"],row["keys"],row["source_expectation_keys"])==(14,2010,32513,1464)
         and row["route"]=="WAIT_B101_EXPECTATION_AND_ADOPTION" and row["overlay_keys"]==0 and
         settings["annual"].keys()=={SCOPE},"FIRST_MONTH61_ANNUAL_SCOPE")
    _,_,_,proof,proof_pin=sources()
    need(settings["real_proof"]==proof_pin,"FROZEN_BUCKET14_RECEIPTS")
    chooser=settings["annual"][SCOPE]
    need(chooser==actual_oracle_pins(proof),"EXACT_REAL_OWNED_ORACLE_PINS")
    ready_ref=chooser["expected_ready"]
    input_ref=chooser["input_acceptance"]
    phase_ref=chooser["oracle_scope"]
    need(Path(ready_ref["path"])==ORACLE_HOME/"EXPECTED_READY.json" and
         Path(input_ref["path"])==ORACLE_HOME/"verified_input_v1/input_receipt.json" and
         Path(phase_ref["path"])==ORACLE/"execution_scope.json","EXACT_OWNED_ORACLE_LOCATIONS")
    ready,scope_ctl=bound(ready_ref),bound(phase_ref)
    need(scope_ctl["status"]==PROOF_STATUS and scope_ctl["production_authorized"] is False and
         scope_ctl["original_source_opens"] is scope_ctl["production_result_opens"] is scope_ctl["effects"] is False and
         scope_ctl["scope"]==ready["scope"] and scope_ctl["bucket"]==14 and
         scope_ctl["scope"]["path"]==str(ORACLE_HOME/"prespecified_scope.json") and
         ready["release_sha256"]==phase_ref["sha256"] and not ready["pending_overlay_years"]
         and set(ready["years"])=={"2010"},"EXACT_OWNED_ORACLE_AUTHORITY")

    source=bound(row["source_readset"])
    schedule=bound(inventory["a97_schedule"])
    bucket,=(b for b in schedule["buckets"] if b["bucket"]==14)
    official,=(r for r in bucket["year_jobs"] if r["year"]==2010)
    need(bucket["readset"]==row["source_readset"] and
         (official["expected_keys"],official["expected_key_sha256"],official["overlay_keys"])==
         (row["keys"],row["full_key_sha256"],0) and
         official["base_encoded_plus_decoded_upper_bytes"]<=256*MIB,"EXACT_A97_BOUNDED_BUCKET")
    wave=module("_month61_first_wave",WAVE/"wave_run.py",settings["code"]["wave"])
    _,adapter,_=wave.components()
    axis,runner=adapter.common()
    need(runner.LAUNCHER_SHA==settings["code"]["launcher"]["sha256"],"PINNED_A92_LAUNCHER")
    plan=axis.formal_plan(14,2010,axis.authority())
    exact=plan["exact_scope"]
    need((exact["keys"],exact["canonical_keys_sha256"],exact["source_ids"])==
         (row["keys"],row["full_key_sha256"],inventory["formal_source_ids"]),"EXACT_C79_ANNUAL_KEYS_AND_SOURCES")
    runner.staged_phase_axis(plan)

    check_pin=settings["code"]["check"]
    check=module("_month61_first_checker",PIPE/"validation/month61_generic/check.py",check_pin)
    context_fn=owned_context(check,check_pin)
    c=check.Controls()
    kernel=check.load_source("_month61_first_b108",check.B108,check.B108_SHA)
    prepared=source["base_input_manifest"]
    chooser=chooser|{"years":[2010]}
    ctx,clocks=context_fn(c,kernel,plan,official,prepared,chooser)
    need((ctx["summary"]["sample_keys"],ctx["summary"]["sample_sha"])==
         (row["source_expectation_keys"],row["source_expectation_keys_sha256"]),"FROZEN_SAMPLE_KEYS")
    for name in ("verified_input_v1/sample_prefix.parquet","expected_v1/expected_rows.jsonl.gz",
                 "expected_v1/dependency_nodes.jsonl.gz"):
        pin=ctx["refs"][name]
        p=Path(pin["path"])
        need(p==ORACLE_HOME/name and p.resolve()==p and p.is_file() and p.stat().st_size==pin["bytes"],
             "ORACLE_BODY_STAT_WITHOUT_OPEN")
    return runner,plan,prepared,chooser,(check,c,kernel,ctx,clocks)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase",choices=("compute","check"))
    parser.add_argument("scope",choices=(SCOPE,))
    parser.add_argument("adoption",type=Path)
    parser.add_argument("sha256")
    parser.add_argument("out",type=Path)
    opt=parser.parse_args()
    need(opt.adoption==ADOPTION_PATH and opt.out==HOME/"runs"/SCOPE and opt.out.resolve()==opt.out,
         "EXACT_FIRST_ANNUAL_ADOPTION_AND_OUTPUT_PATH")
    adoption,settings,inventory,row=original.approval(opt.adoption,opt.sha256,opt.scope,"annual")
    env=original.current_attempt(opt.scope,opt.phase)
    need(env["mode"] in ("fresh","checkpoint"),"FIRST_ANNUAL_CHECKPOINT_MODE")
    loaded=bind_annual(settings,inventory,row)
    target=original.produce if opt.phase=="compute" else original.independent
    target(opt.scope,opt.out,env,adoption,settings,loaded)


if __name__=="__main__":
    main()
