"""Observe the actual 032/040 release before the original single joint dispatch."""
import argparse
import ast
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
LANES=HERE.parents[1]
DONOR=HERE.with_name("daily_month_next_after_wave27_managed_candidate")/"controller_after_cross.py"
DONOR_SHA="348a7037405034411c78811763c2b88802ada819e0466296f58a10e1569c6348"
raw=DONOR.read_bytes()
if DONOR.resolve()!=DONOR or sha256(raw).hexdigest()!=DONOR_SHA:
    raise ValueError("EXACT_ORIGINAL_MANAGED_PAIR_COORDINATOR_SOURCE_DRIFT")
tree=ast.parse(raw)
omit={"release_manifest","wait_cross","main"}
body=[]
for node in tree.body:
    if isinstance(node,ast.FunctionDef) and node.name in omit:
        continue
    if isinstance(node,ast.If) and ast.unparse(node.test)=="__name__ == '__main__'":
        continue
    body.append(node)
base=ast.unparse(ast.Module(body,type_ignores=[]))
for old,new in (
    ("day02-month33-after-cross016-024","day03-month36-after-cross032-040"),
    ("other39-daily6.02.2024","other39-daily6.03.2024"),("month61.33.2018","month61.36.2018"),
    ("RUN_DAILY02_2024_AND_MONTH33_2018_AFTER_FISCAL130","RUN_DAILY03_2024_AND_MONTH36_2018_AFTER_FISCAL132"),
    ("DAY02_MONTH33","DAY03_MONTH36"),("[905, 54030066]","[906, 54092922]"),
    ("[663, 19093915]","[664, 19121914]"),("94065","90855"),
    ('proof["terminal"] == cross["cross_terminal"]','proof["terminal"] == cross["cross_terminal"] and proof["release"] == cross["same_inode_release"]'),
    ('datetime.fromisoformat(proof["closed_at"])','datetime.fromisoformat(proof["completed_at"])'),
):
    # AST unparse uses single quotes for string literals.
    if old.startswith('proof["'):
        old=old.replace('"',"'")
        new=new.replace('"',"'")
    if old.startswith('datetime.'):
        old=old.replace('"',"'")
        new=new.replace('"',"'")
    if old not in base:
        raise ValueError("EXACT_ORIGINAL_PAIR_COORDINATOR_BIND_SITE_CHANGED:"+old)
    base=base.replace(old,new)
exec(compile(base,str(DONOR),"exec"),globals())
PRIOR=LANES/"cross26/wave19_2017_00_032_040_after_month29_candidate/controller_after_actual_month29_001"
RELEASE_SHA=None
WAIT_SECONDS=7200


def release_manifest():
    manifest=HERE/"RELEASE.json"
    ref=pin(manifest)
    need(RELEASE_SHA==ref["sha256"],"EXACT_NEW_PAIR_RELEASE_REQUIRED")
    for source in read(manifest)["members"].values():
        path=Path(source["path"])
        need(path.is_relative_to(HERE) and path.resolve()==path and pin(path)==source,"SEALED_NEW_PAIR_SOURCE_DRIFT:"+str(path))
    return [ref]


def invoke(out,name,entry,*args):
    argv=[sys.executable,"-I","-B",str(entry),*args]
    with subprocess.Popen(argv,cwd=support.ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as child:
        launched=seal(out/(name+".LAUNCH.json"),{"pid":child.pid,"argv":argv,"at":now().isoformat()})
        stdout,stderr=child.communicate()
    seal(out/(name+".WAIT.json"),{"source":"ACTUAL_CHILD_WAIT","pid":child.pid,"at":now().isoformat(),
         "launch":launched,"exit":child.returncode,"stdout":stdout,"stderr":stderr})
    need(child.returncode==0,"ORIGINAL_DAILY03_MONTH36_CHILD_FAILED:"+name)
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        lines=stdout.rstrip().splitlines()
        records=[line for line in lines if line.strip().startswith("{")]
        need(name in {"08-post-once","09-final-readback"} and records==lines[-1:],
             "ORIGINAL_FORMAL_STDOUT_UNIQUE_FINAL_JSON_REQUIRED")
        return json.loads(records[0])


def wait_cross():
    start=read(PRIOR/"START.json")
    need(start["scope"]=="cross26.00.2017" and start["segment"]=="032_040","EXACT_ACTIVE_CROSS032_040_WATCH_REQUIRED")
    process=watcher_identity(start["pid"])
    deadline=time.monotonic()+WAIT_SECONDS
    result_path=PRIOR/"RESULT.json"
    while not result_path.is_file():
        if (PRIOR/"FAILURE.json").is_file() or not process or watcher_identity(start["pid"])!=process:
            if result_path.is_file():
                break
            raise ValueError("ORIGINAL_CROSS032_040_STOPPED_PRESERVE")
        need(time.monotonic()<deadline,"ORIGINAL_CROSS032_040_WAIT_WINDOW_ENDED")
        time.sleep(8)
    result=read(result_path)
    ready=subprocess.run([sys.executable,"-I","-B",str(MANAGED/"scope_preview.py")],cwd=support.ROOT,
                         capture_output=True,text=True,timeout=60,check=False)
    need(ready.returncode==0 and not ready.stderr,"EXACT_LIVE_CROSS_MONTH29_FISCAL132_READBACK_REQUIRED:"+ready.stdout[-500:])
    custody=json.loads(ready.stdout)["custody"]
    confirmed=custody["cross_if_preceded"]
    need(result["status"]=="CROSS032_040_ACTUAL_ORIGINAL_A_B_AND_RELEASE_PROVED"
         and confirmed["watcher"]==pin(result_path) and confirmed["terminal"]==result["terminal"]
         and confirmed["release"]==result["same_inode_release"] and result["formal_bucket_credit"]==0,
         "ACTUAL_CROSS032_040_WATCH_PROJECTION_DRIFT")
    return result|{"cross_terminal":confirmed["terminal"],"fiscal_formal":custody["fiscal"]["final"]}


def main():
    global RELEASE_SHA, WAIT_SECONDS
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["verify","run"])
    parser.add_argument("--release-sha256",required=True)
    parser.add_argument("--wait-seconds",type=int,default=7200)
    args=parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and 30<=args.wait_seconds<=21600,
         "EXACT_DAILY03_MONTH36_ORIGINAL_COORDINATOR_INVOKE")
    RELEASE_SHA,WAIT_SECONDS=args.release_sha256,args.wait_seconds
    root=release_manifest()
    if args.action=="verify":
        print(json.dumps({"status":"SEALED_DAILY03_MONTH36_COORDINATOR_SOURCES_VERIFIED_NO_ACTION",
                          "release":root,"prior":str(PRIOR),"job":JOB_NAME},ensure_ascii=False))
        return 0
    need(os.environ.get("CODEX_THREAD_ID")==support.CONTROLLER,"EXACT_ORIGINAL_COORDINATOR_CHAT_REQUIRED")
    need(not any((MANAGED/name).exists() for name in ("QUEUE_SCAN.json","BOUND_QUEUE.json","PREDECESSORS.json","PAIR_INPUTS.json")),
         "FRESH_SINGLE_STAGE_OWNER_REQUIRED_PRESERVE_EXISTING_METADATA")
    out=HERE/"controller_after_cross_run_001"
    out.mkdir()
    try:
        run(out,root)
    except (ValueError,OSError,TypeError,KeyError,subprocess.SubprocessError) as error:
        seal(out/"FAILURE.json",{"status":"PRESERVE_EXACT_DAILY03_MONTH36_ATTEMPT","at":now().isoformat(),
                                  "job":JOB_NAME,"reason":str(error)})
        print(str(error),file=sys.stderr)
        return 75
    return 0


if __name__=="__main__":
    raise SystemExit(main())
