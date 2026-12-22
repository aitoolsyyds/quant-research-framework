"""Build isolated scheduler controls. Live configuration requires the coordinator slot."""
from csv import DictReader
from gzip import open as gzip_open
import os
from pathlib import Path
import re
import shutil
from statistics import stdev
import subprocess
import sys

from common import *
from entry import CHECK_TASK,FIXTURE,FIXTURE_MANIFEST,LIVE,SLICE_EXPECTED,TEST_STATE,authorization

PACKAGE=HERE/"LAUNCH_PACKAGE.json"
PREVIEW_CONFIG=HERE/"LIVE_PREVIEW_CONFIG.json"
PREVIEW_POLICY=HERE/"LIVE_PREVIEW_POLICY.json"
CHECK_CONFIG=HERE/"CHECK_ONLY_CONFIG.json"
CHECK_POLICY=HERE/"CHECK_ONLY_POLICY.json"
ZERO_SHA="0"*64
STAGE=dict(schema_version=1,stage="calculation_correctness_only",efficacy_authorized=False)
CLASSES={
    "production":dict(lane="production",rss_bytes=1<<30,threads=2,output_bytes=256<<20),
    "comparison":dict(lane="comparison",rss_bytes=1<<30,threads=2,output_bytes=256<<20),
}


def expected():
    from pyarrow.parquet import ParquetFile
    r=read(REQUEST)
    old=read(OLD/"READBACK.json")
    path=match(old["source_frame"])
    need(path.is_relative_to(OLD/"runs"/str(NATIVE)/str(NATIVE)/"source_frame"),"EXACT_SEALED_EXPECTATION_SOURCE")
    columns=["native_security_id","date","close","close_purpose_quality_ready","close_domain_ready"]
    rows=ParquetFile(path).read(columns=columns).to_pylist()
    need(all(row["native_security_id"]==NATIVE for row in rows),"SEALED_EXPECTATION_NATIVE")
    close={row["date"].isoformat():row for row in rows}
    need(len(close)==len(rows),"UNIQUE_SEALED_EXPECTATION_DATES")
    with gzip_open(match(r["calendar"]),"rt",newline="") as stream:
        sessions=[row["session_date"] for row in DictReader(stream)]
    index={day:i for i,day in enumerate(sessions)}
    values=[]
    for day in DATES:
        i=index[day]
        window=sessions[i-4:i+1]
        need(len(window)==5,"FIVE_CLOSE_SESSIONS")
        cells=[close[d] for d in window]
        need(all(c["close"]>0 and c["close_purpose_quality_ready"] and c["close_domain_ready"] for c in cells),
             "QUALIFIED_SEALED_CLOSE")
        raw=[cell["close"] for cell in cells]
        values.append(dict(key=[day,f"SHARADAR:{NATIVE}","QLIB::STD","QLIB::STD"],
                           sessions=window,closes=raw,value=stdev(raw)/raw[-1]))
    return write(SLICE_EXPECTED,dict(status="PREREGISTERED_FOUR_INDEPENDENT_STD_CANDIDATE_VALUES",
                 before_any_native_candidate_production=not LIVE.exists(),request=pin(REQUEST),
                 source=old["source_frame"],target_sha256=r["target_sha256"],tolerance=r["original_tolerance"],
                 formula="Std($close, 5)/$close",original_frozen_numeric_sample_count=0,rows=values))


def copy_fixture():
    old=V1/"compact_shadow"
    result=read(V1/"RESULT.json")
    model=read(match(result["compact_reconstruction"]))
    original=read(match(model["shadow_root"]))
    inner=read(match(model["shadow_native"]))
    target=FIXTURE/str(NATIVE)
    target.mkdir(parents=True)
    members=[]
    def clone(ref,path):
        before=match(ref)
        need(before.is_relative_to(old) and path.is_relative_to(FIXTURE),"SHADOW_COPY_OWNER")
        with before.open("rb") as stream,path.open("xb") as dest:
            shutil.copyfileobj(stream,dest)
        after=pin(path)
        need(after==ref|dict(path=str(path)),"SHADOW_COPY_SHA")
        members.append(after)
        return after
    window=clone(model["new_coordinate_path"],target/"coordinate_window.parquet")
    blocks=[]
    for ref in inner["blocks"]:
        source=match(ref)
        commit=read(source)
        folder=target/source.parent.name
        folder.mkdir()
        tables={name:clone(table,folder/(name+".parquet")) for name,table in commit["tables"].items()}
        blocks.append(write(folder/"COMMIT.json",commit|dict(window=window,tables=tables)))
    native=write(target/"READY.json",inner|dict(blocks=blocks))
    root=write(FIXTURE/"READY.json",original|dict(natives=[native]))
    binding=write(FIXTURE/"SCOPE.json",original["binding"])
    need(len(members)==442 and len(blocks)==63,"CHECK_ONLY_FIXTURE_SIZE")
    return write(FIXTURE_MANIFEST,dict(status="CHECK_ONLY_SEALED_SHADOW",version=VERSION,
                  original_shadow=result["compact_reconstruction"],keys=original["keys"],binding=original["binding"],
                  controls=[root,native,binding,*blocks],table_members=members,production_invoked=False))


def worker(role,tail=None):
    args=[str(PY),"-B","-u",str(HERE/"entry.py"),role,str(REQUEST),pin(REQUEST)["sha256"],str(NATIVE),str(LIVE)]
    if tail is not None:
        args.append(tail)
    return args


def documents(config,policy,slot_sha=None,fixture=False):
    pkg=read(PACKAGE)
    for ref in pkg["pins"]:
        match(ref)
    root,task_id,out=(TEST_STATE,CHECK_TASK,FIXTURE) if fixture else (STATE,TASK,LIVE)
    inputs=[pin(REQUEST),pin(RELEASE),pin(SLICE_EXPECTED),pin(PACKAGE)]
    if fixture:
        inputs.append(pin(FIXTURE_MANIFEST))
        command,check=[],worker("check-shadow")
    else:
        command,check=worker("compute",slot_sha),worker("check",slot_sha)
        if slot_sha!=ZERO_SHA:
            inputs.append(pin(SLOT))
    resources=dict(production_slots=1,comparison_slots=1,min_free_disk_bytes=8<<30,
                   memory_budget_bytes=2<<30,classes=CLASSES,log_bytes=2<<20)
    info=dict(id=task_id,family="PRICE265",dependencies=[],command=command,check_command=check,cwd=str(ROOT),
              inputs=inputs,outputs=[str(out)],resume_policy="reuse_only" if fixture else "fresh_only",
              resource_class="production",check_resource_class="comparison",timeout_seconds=7200,max_attempts=1)
    entries=[]
    for role,argv in (("compute",command),("check",check)):
        if not argv:
            continue
        limits=dict(rss_bytes=1<<30,threads=2,output_bytes=256<<20,timeout_seconds=7200)
        entry=dict(role=role,argv_prefix=argv[:4],tail_regex=[re.escape(x) for x in argv[4:]],
                   cwd=str(ROOT),pins=[pin(PY),*pkg["pins"]],limits=limits,checkpoint_safe=False,
                   output_schema="declared_outputs_v1" if role=="compute" else "validator_receipt_v1")
        if role=="compute":
            entry["output_args"]=[4]
        entries.append(entry)
    conf=write(config,STAGE|dict(resource_limits=resources,tasks=[info],scope=dict(version=VERSION,native=NATIVE,
                 days=DATES if not fixture else "sealed V1 year copied for checker-only validation",
                 isolated=True,formal_credit=0)))
    pol=write(policy,STAGE|dict(state_dir=str(root),output_roots=[str(OUTPUTS)],entries=entries))
    return conf,pol


def build():
    expected_pin=expected()
    fixture=copy_fixture()
    release=read(RELEASE)
    programs=[pin(HERE/name) for name in ("common.py","entry.py","scheduler_import.py","adopted_original_bridge.py","operational.py")]
    list_of_refs={ref["path"]:ref for ref in programs+release["code"]+release["scheduler_members"]}
    need(len(list_of_refs)==len(programs)+len(release["code"])+len(release["scheduler_members"]),"LAUNCH_PIN_COLLISION")
    package=write(PACKAGE,dict(version=VERSION,pins=list(list_of_refs.values()),request=pin(REQUEST),
                  release=pin(RELEASE),expected=expected_pin,fixture=fixture,
                  shared_lock=str(GLOBAL_LOCK),activation="requires later exact coordinator slot plus inherited production lease",
                  no_production_permission_issued=True))
    preview=documents(PREVIEW_CONFIG,PREVIEW_POLICY,ZERO_SHA)
    check=documents(CHECK_CONFIG,CHECK_POLICY,fixture=True)
    print(raw_bytes(dict(package=package,preview=preview,checker_only=check)).decode())


def launch(slot_sha,lease_fd):
    need(type(lease_fd)==int and lease_fd>=3,"INHERITED_DESCRIPTOR_REQUIRED")
    r=read(REQUEST)
    slot=authorization(slot_sha,r)
    need(slot["package"]==pin(PACKAGE),"EXACT_LAUNCH_PACKAGE_AUTHORIZATION")
    descriptor=os.fstat(lease_fd)
    actual=GLOBAL_LOCK.stat()
    need((descriptor.st_dev,descriptor.st_ino)==(actual.st_dev,actual.st_ino),"PRODUCTION_LEASE_OBJECT_MISMATCH")
    compiled=HERE/"live_controls"
    compiled.mkdir()
    config,policy=(compiled/name for name in ("CONFIG.json","POLICY.json"))
    documents(config,policy,slot_sha)
    cmd=[str(PY),"-B","-u",str(SCHEDULER),"--config",str(config),"--policy",str(policy),
         "run","--production-lease-fd",str(lease_fd),"--production-lease-path",str(GLOBAL_LOCK)]
    # The installed scheduler verifies an actual held lease and passes it to its original supervisor.
    return subprocess.run(cmd,pass_fds=(lease_fd,),check=False).returncode


if __name__=="__main__":
    if sys.argv[1:]==["build"]:
        build()
    elif len(sys.argv)==4 and sys.argv[1]=="run-authorized":
        sys.exit(launch(sys.argv[2],int(sys.argv[3])))
    else:
        raise SystemExit("Use build or run-authorized <coordinator-slot-sha256> <inherited-fd>.")
