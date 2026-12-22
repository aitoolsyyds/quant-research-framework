"""Run the frozen B101 independent phases with one owned bucket/year workspace."""
import argparse
import ast
from collections import Counter
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent))
from controls import B101, MIB, NUM, PROJ, bound, doc, module, need, publish, read

OWN = HERE/"bucket_14"
SCOPE = OWN/"prespecified_scope.json"
PLAN = HERE/"execution_scope.json"
PHASES = ("input","expected","readback")
READY_SHA = "cae86d9dcac415417775ec5073ee92a03ef18b432c30cee771a3cbca035a0eb3"
PROGRAM_SHA = "63188cd863b30aab37207bfbee5995060fc936169a0eacbac9f8b05572a84a3b"
LIMITS = dict(encoded_prepared=51200688,decoded_arrow=256*MIB,output=64*MIB,reserve=8*2**30,rss=1024*MIB)
STATUS = "OWNED_EXACT_B101_BUCKET14_2010_CALCULATION_CHECK_ONLY"
REFERENCE_PLAN = HERE/"reference_input_plan.json"
B75 = NUM/"B_桶08余13年独立预期_v75"
B75_READY = "8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b"



def prepare():
    original,ref=doc(HERE.parent/"FIRST_ORACLE_SCOPE_METADATA.json",READY_SHA)
    need(original["status"]=="A97_PREQUOTE_SCOPE_LOCKED" and original["bucket"]==14 and
         set(original["years"])=={"2010"} and len(original["sources"])==61 and
         original["independent_samples"]==1464 and original["full_structure_keys"]==32513 and
         original["expected_frame_count"]==143 and original["expected_frame_rows"]==43168 and
         original["expected_file_count"]==11 and original["expected_read_bytes"]==LIMITS["encoded_prepared"],
         "FROZEN_FIRST_REPRESENTATIVE_SCOPE")
    refs=original["public_reference_pins"]
    need(len(refs)==3 and sum(p["bytes"] for p in refs.values())==301548 and
         len({p["path"] for p in original["exact_prepared_parts"]})==11 and
         sum(p["bytes"] for p in original["exact_prepared_parts"])==LIMITS["encoded_prepared"],
         "EXACT_ONE_PASS_INPUT_BUDGET")
    for pin in [*original["exact_prepared_parts"],*refs.values()]:
        p=Path(pin["path"])
        need(p.resolve()==p and p.is_file() and p.stat().st_size==pin["bytes"],"PREPARED_INPUT_STAT")
    need(shutil.disk_usage(HERE).free>=LIMITS["reserve"]+LIMITS["output"],"PREPARE_DISK_RESERVE")
    own_archive,_=doc(HERE.parent/"PUBLIC_PLAN_READY.json")
    script=own_archive["code"]["oracle"]
    need(script["sha256"]==PROGRAM_SHA and read(B101/"adapter.py")[0]==script,"FROZEN_B101_SCRIPT")
    OWN.mkdir()
    scope_ref=publish(SCOPE,original)
    need(scope_ref["sha256"]==ref["sha256"],"SCOPE_BYTES_MUST_STAY_FROZEN")
    pin=publish(PLAN,dict(status=STATUS,source_scope=ref,scope=scope_ref,bucket=14,phases=list(PHASES),
                    adapter=script,prepared_parts=original["exact_prepared_parts"],public_reference_pins=refs,
                    threads=2,budgets=LIMITS,original_source_opens=False,production_result_opens=False,
                    production_authorized=False,effects=False))
    print(pin)


def reference_plan():
    configured,plan_pin=doc(PLAN)
    ready,pin=doc(B75/"EXPECTED_READY.json",B75_READY)
    by_relative={p["relative_path"]:p for p in ready["files"]}
    aliases={}
    for name,original in configured["public_reference_pins"].items():
        path=B75/"verified_input_v1"/name
        relative=by_relative[str(path.relative_to(B75))]
        candidate={k:relative[k] for k in ("bytes","sha256")} | {"path":str(path)}
        need(path.resolve()==path and path.is_file() and path.stat().st_size==candidate["bytes"] and
             all(candidate[k]==original[k] for k in ("sha256","bytes")),
             "PINNED_BYTE_IDENTICAL_B75_REFERENCE")
        aliases[name]=candidate
    need(len(aliases)==3 and sum(p["bytes"] for p in aliases.values())==301548,
         "ORIGINAL_301548_PUBLIC_REFERENCE_BYTES")
    print(publish(REFERENCE_PLAN,dict(execution_plan=plan_pin,source=pin,public_references=aliases,
                same_bytes_as_d74_reference_pins=True,changes_to_oracle=False)))


def owned_phase(program):
    raw_pin,raw=read(B101/"adapter.py")
    need(raw_pin["sha256"]==PROGRAM_SHA,"FROZEN_B101_FUNCTION")
    target,=(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=="phase_run")
    source=ast.get_source_segment(raw.decode(),target)
    edits={
        "release_path.parent==CTL":"release_path==OWNED_EXECUTION_SCOPE",
        "'RELEASED_A97_INDEPENDENT_EXPECTATION_SCOPE'":"OWNED_STATUS",
        "own.parent.is_relative_to(HERE) and own.parent.parent==HERE":"own==OWNED_OUTPUT",
    }
    for old,new in edits.items():
        need(source.count(old)==1,"B101_EXACT_BOUNDARY_PATCH_POINT")
        source=source.replace(old,new)
    vars(program).update(OWNED_EXECUTION_SCOPE=PLAN,OWNED_STATUS=STATUS,OWNED_OUTPUT=OWN)
    exec(compile(source,str(raw_pin["path"])+":owned_path_binding","exec"),vars(program))


def phase(mode,digest):
    release,pin=doc(PLAN,digest)
    scope=bound(release["scope"])
    need(release["status"]==STATUS and release["budgets"]==LIMITS,
         "FIXED_RESOURCE_LIMITS")
    need(release["source_scope"]["sha256"]==release["scope"]["sha256"]==READY_SHA and
         release["prepared_parts"]==scope["exact_prepared_parts"] and
         release["public_reference_pins"]==scope["public_reference_pins"] and release["phases"]==list(PHASES),
         "FIXED_PRIVATE_SCOPE")
    program=module("_b101_owned_independent",B101/"adapter.py",release["adapter"])
    owned_phase(program)
    relative_data={".parquet",".zip",".gz",".npz",".arrow",".pkl",".csv",".zst",".bin",".sqlite3"}
    eligible={Path(p["path"]):p["bytes"] for p in release["prepared_parts"]}
    aliases,alias_pin=doc(REFERENCE_PLAN)
    need(aliases["execution_plan"]==pin and aliases["source"]["sha256"]==B75_READY and
         set(aliases["public_references"])==set(release["public_reference_pins"]) and
         all(alias["path"]==str(B75/"verified_input_v1"/name) and
             all(alias[k]==release["public_reference_pins"][name][k] for k in ("bytes","sha256"))
             for name,alias in aliases["public_references"].items()),"EXACT_PUBLIC_REFERENCE_ALIASES")
    ref_paths={Path(p["path"]):p["bytes"] for p in aliases["public_references"].values()}
    allowed=(eligible|ref_paths) if mode=="input" else {}
    external=Counter()
    attempted=Counter()
    owned_data=Counter()
    denied=[]
    recording=True

    def audit(event,args):
        if not recording or event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        p=Path(os.fsdecode(args[0])).absolute()
        if not p.is_relative_to(PROJ):
            return
        if any("dependency_windows" in part for part in p.parts):
            denied.append(str(p))
            raise ValueError("UNAPPROVED_MONTH61_DEPENDENCY")
        flags=args[2]
        if flags & (os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            need(p.is_relative_to(HERE),"ONLY_OWNED_MONTH61_WRITES")
        elif p.suffix in relative_data:
            if p.is_relative_to(HERE):
                owned_data[str(p)]+=1
            else:
                attempted[str(p)]+=1
                if not (p in allowed and attempted[str(p)]==1 and p.stat().st_size==allowed[p]):
                    denied.append(str(p))
                    raise ValueError("UNAPPROVED_OR_REPEATED_NUMERIC_READ:"+str(p))
                external[str(p)]+=1

    sys.addaudithook(audit)
    failure=None
    try:
        program.phase_run(mode,14,PLAN,pin["sha256"])
        need(set(external)=={str(p) for p in allowed},"INCOMPLETE_EXTERNAL_READSET")
    except BaseException as exc:
        failure=f"{type(exc).__name__}: {exc}"
        raise
    finally:
        recording=False
        publish(HERE/f"{mode}_opens_{os.getpid()}.json",dict(
            mode=mode,pid=os.getpid(),execution_plan=pin,completed=failure is None,failure=failure,
            external_data_opens=dict(external),attempted_external_data_opens=dict(attempted),
            reference_alias_binding=alias_pin,own_data_opens=dict(owned_data),denied_paths=denied,
            external_declared_file_size_sum=sum(allowed.get(Path(p),0) for p in external),
            original_table_opens=0 if not denied else None,real_production=False,effects=False))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase",choices=("prepare","bind-reference-aliases",*PHASES))
    parser.add_argument("--scope-sha256")
    args=parser.parse_args()
    if args.phase=="prepare":
        prepare()
    elif args.phase=="bind-reference-aliases":
        reference_plan()
    else:
        need(args.scope_sha256 is not None,"EXACT_OWNED_EXECUTION_PLAN_PIN")
        phase(args.phase,args.scope_sha256)


if __name__=="__main__":
    main()
