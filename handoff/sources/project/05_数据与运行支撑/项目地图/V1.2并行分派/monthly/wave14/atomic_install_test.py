"""SIGKILL actual install subprocesses around publication and verify independent retry."""
from hashlib import sha256
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys

from deploy import HERE, STAMP, VERSION, check_tree, install, path_signature, publish_directory, write_exclusive
from release_entry import require, signed_file

SELF = Path(__file__).resolve()


def report_point(phase, staged, final):
    print(json.dumps({"phase":phase,"pid":os.getpid(),"staged":str(staged),"final":str(final)}),flush=True)
    require(sys.stdin.read(1)=="q","TEST_GATE_REQUIRED")


def hooked_install(phase, parent, bundle_sha, manifest_sha):
    import deploy

    def save(path, content):
        if phase=="before_stamp" and path.name==STAMP:
            report_point(phase,path.parent,parent/VERSION)
        write_exclusive(path,content)
        if phase=="corrupt_stage" and path.name=="contracts.py":
            path.write_bytes(content+b"\n# synthetic stage corruption\n")

    def publish(staged, final):
        if phase=="before_publish":
            report_point(phase,staged,final)
        publish_directory(staged,final)
        if phase=="after_publish":
            report_point(phase,staged,final)

    deploy.write_exclusive=save
    deploy.publish_directory=publish
    print(json.dumps(install(parent,bundle_sha,manifest_sha)),flush=True)


def inspect_tree(root):
    if not root.exists():
        return None
    names={}
    for path in sorted([root,*root.rglob("*")]):
        st=path.lstat()
        require(not path.is_symlink(),"UNEXPECTED_TEST_SYMLINK")
        item={"ino":st.st_ino,"mtime_ns":st.st_mtime_ns,"device":st.st_dev}
        if path.is_file():
            item["sha256"]=sha256(path.read_bytes()).hexdigest()
        names[path.relative_to(root).as_posix()]=item
    return names


def gated_child(phase, parent, bundle_sha, manifest_sha):
    argv=[sys.executable,"-B",str(SELF),"hook",phase,str(parent),bundle_sha,manifest_sha]
    process=subprocess.Popen(argv,text=True,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    try:
        ready,_,_=select.select([process.stdout],[],[],8)
        require(ready,"INSTALL_PROBE_TIMEOUT")
        line=process.stdout.readline()
        require(line,"INSTALL_PROBE_MISSING_MARKER")
        gate=json.loads(line)
        staged=Path(gate["staged"])
        require(gate["phase"]==phase and process.pid==gate["pid"] and Path(gate["final"])==parent/VERSION
                and parent in staged.parents and parent.stat().st_dev==staged.parent.stat().st_dev,
                "INSTALL_PROBE_POINT_UNBOUND")
        return process,gate,argv
    except BaseException:
        process.kill()
        process.communicate(timeout=5)
        raise


def retry(parent, bundle_sha, manifest_sha, expected):
    args=[sys.executable,"-B",str(HERE/"deploy.py"),"install","--parent",str(parent),
          "--bundle-sha256",bundle_sha,"--manifest-sha256",manifest_sha]
    child=subprocess.run(args,capture_output=True,text=True,timeout=8)
    require(child.returncode==expected,child.stderr or child.stdout)
    return {"argv":args,"exit":child.returncode,"result":json.loads(child.stdout if expected==0 else child.stderr)}


def killed_case(case, parent, bundle_sha, manifest_sha):
    final=parent/VERSION
    child,point,argv=gated_child(case,parent,bundle_sha,manifest_sha)
    staged=Path(point["staged"])
    try:
        absent_before_commit=not final.exists()
        require(absent_before_commit==(case!="after_publish"),"PARTIAL_FINAL_PATH_EXPOSED")
        stamp=(staged if absent_before_commit else final)/STAMP
        require(stamp.exists()==(case!="before_stamp"),"WRONG_STAMP_KILL_POINT")
        if stamp.exists():
            binding=json.loads(stamp.read_bytes())
            require(binding["root_path"]==str(final) and binding["entry_path"]==str(final/"entry.py")
                    and binding["path_binding_sha256"]==path_signature(final,final/"entry.py",manifest_sha),
                    "STAGED_SIGNATURE_TARGETS_TEMP_PATH")
        child.send_signal(signal.SIGKILL)
        out,err=child.communicate(timeout=8)
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=8)
    require(child.returncode==-signal.SIGKILL,"REAL_SIGKILL_NOT_OBSERVED " + out + err)
    stage_before=inspect_tree(staged.parent)
    final_before=inspect_tree(final)
    first=retry(parent,bundle_sha,manifest_sha,0)
    outcome="INSTALLED_ISOLATED_VERSION" if absent_before_commit else "ALREADY_INSTALLED"
    require(first["result"]["status"]==outcome,"RETRY_DID_NOT_RECOVER_CORRECT_STATE")
    verified=check_tree(final,manifest_sha,first["result"]["path_binding_sha256"])
    require(verified["entry_path"]==str(final/"entry.py") and stage_before==inspect_tree(staged.parent),
            "RECOVERY_CHANGED_INTERRUPTED_STAGE")
    if final_before is not None:
        require(final_before==inspect_tree(final),"RETRY_REPLACED_ALREADY_PUBLISHED_VERSION")
    installed_before=inspect_tree(final)
    second=retry(parent,bundle_sha,manifest_sha,0)
    require(second["result"]["status"]=="ALREADY_INSTALLED" and installed_before==inspect_tree(final),
            "NON_IDEMPOTENT_INSTALLED_RETRY")
    return {"hook":point,"argv":argv,"interrupted_exit":child.returncode,
            "final_path_visible_at_signal":not absent_before_commit,"sealed_at_signal":case!="before_stamp",
            "interrupted_stage_after_signal":stage_before,"retry":first,"idempotent_retry":second,
            "final_binding":verified,"interrupted_stage_preserved":True}


def test_existing_unknown(parent, bundle_sha, manifest_sha):
    final=parent/VERSION
    final.mkdir()
    marker=final/"unknown.txt"
    marker.write_text("This non-installation must remain as-is.\n")
    before=inspect_tree(final)
    refused=retry(parent,bundle_sha,manifest_sha,2)
    require(before==inspect_tree(final),"EXISTING_UNKNOWN_VERSION_CHANGED")
    require(refused["result"]["reason"]=="UNBOUND_FILE "+str(final/"MANIFEST.json"),"UNKNOWN_PATH_NOT_REFUSED")
    return refused | {"unknown_path_preserved":True}


def test_atomic_race(parent,bundle_sha,manifest_sha):
    final=parent/VERSION
    child,point,argv=gated_child("before_publish",parent,bundle_sha,manifest_sha)
    try:
        final.mkdir()
        before=inspect_tree(final)
        stdout,stderr=child.communicate("q",timeout=8)
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate(timeout=8)
    require(child.returncode==1 and "File exists" in stderr and before==inspect_tree(final),
            "ATOMIC_RENAME_REPLACED_RACING_EMPTY_DIRECTORY "+stdout+stderr)
    return {"hook":point,"argv":argv,"interrupted_exit":child.returncode,"stderr":stderr,
            "racing_empty_directory_preserved":True}


def test_corrupt_stage(parent,bundle_sha,manifest_sha):
    argv=[sys.executable,"-B",str(SELF),"hook","corrupt_stage",str(parent),bundle_sha,manifest_sha]
    child=subprocess.run(argv,capture_output=True,text=True,timeout=8)
    require(child.returncode==1 and "STAGED_FILE_DIGEST_CHANGED scheduler_v2/contracts.py" in child.stderr
            and not (parent/VERSION).exists(), "CORRUPTED_STAGE_WAS_PUBLISHED")
    failed_stage,=parent.glob(f".{VERSION}.stage-*")
    before=inspect_tree(failed_stage)
    recovered=retry(parent,bundle_sha,manifest_sha,0)
    require(before==inspect_tree(failed_stage),"FAILED_STAGE_WAS_CHANGED_DURING_RETRY")
    return {"argv":argv,"exit":child.returncode,"refusal":child.stderr,"retry":recovered,
            "corrupted_stage_preserved":True}


def execute(bundle_sha,manifest_sha,report):
    require(report.parent==HERE and not report.exists(),"NEW_WAVE14_REPORT_REQUIRED")
    root=report.with_suffix(".cases")
    root.mkdir()
    canonical=HERE/"installed"/VERSION
    canonical_before=inspect_tree(canonical)
    original_probe=HERE/"moderator_install_kill_probe"/"slot"/VERSION
    original_probe_before=inspect_tree(original_probe)
    require(original_probe_before is not None and STAMP not in original_probe_before,"ORIGINAL_PARTIAL_EVIDENCE_MISSING")
    old_release=json.loads((HERE.parent/"wave13/RELEASE.json").read_bytes())["legacy-serial"]
    pins=[old_release["monthly_phase_supervisor"],*old_release["modules"].values()]

    def empty_slot(label):
        parent=root/label
        parent.mkdir()
        return parent

    cases={x:killed_case(x,empty_slot(x),bundle_sha,manifest_sha)
           for x in ("before_stamp","before_publish","after_publish")}
    unknown=test_existing_unknown(empty_slot("unknown_final"),bundle_sha,manifest_sha)
    racer=test_atomic_race(empty_slot("concurrent_empty_final"),bundle_sha,manifest_sha)
    damaged=test_corrupt_stage(empty_slot("corrupt_stage"),bundle_sha,manifest_sha)
    independent=empty_slot("unrelated_stage")
    unrelated=independent/f".{VERSION}.stage-unrelated"
    unrelated.mkdir()
    (unrelated/"unknown.txt").write_text("A different owner left this.\n")
    prior=inspect_tree(unrelated)
    install_result=retry(independent,bundle_sha,manifest_sha,0)
    require(prior==inspect_tree(unrelated),"UNRELATED_STAGE_REMOVED")
    require(canonical_before==inspect_tree(canonical),"CANONICAL_INSTALLED_CANDIDATE_CHANGED")
    require(original_probe_before==inspect_tree(original_probe),"ORIGINAL_MODERATOR_RESIDUE_CHANGED")
    require(all(signed_file(Path(pin["path"]))[1]==pin for pin in pins),"ORIGINAL_RUNTIME_CODE_CHANGED")
    value={"status":"PASS_REAL_INSTALL_SIGKILL_RETRY","cases":cases,"unknown_final":unknown,"atomic_race":racer,
           "invalid_staging_content":damaged,
           "unrelated_stage_preserved":True,"unrelated_stage_install":install_result,
           "canonical_existing_version_preserved":True,"existing_legacy_partial_preserved":True,
           "original_runtime_source_preserved":True,"production_started":False}
    with report.open("x") as out:
        json.dump(value,out,ensure_ascii=False,indent=2)
        out.write("\n")
    print(json.dumps(signed_file(report)[1],ensure_ascii=False))


if __name__=="__main__":
    action,*args=sys.argv[1:]
    if action=="hook":
        phase,parent,zip_sha,man_sha=args
        hooked_install(phase,Path(parent),zip_sha,man_sha)
    else:
        require(action=="run","SELECT_RUN")
        execute(args[0],args[1],Path(args[2]).resolve())
