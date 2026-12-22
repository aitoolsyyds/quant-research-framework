"""Run real installed and fallback native code against temporary synthetic plans only."""
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import ModuleType

HERE = Path(__file__).resolve().parent
W13 = HERE.parent / "wave13"
SELF = Path(__file__).resolve()
MONTH = "synthetic-month-33-2012"


def load(label, source):
    spec = importlib.util.spec_from_file_location(label, source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def require(condition, message):
    if not condition:
        raise AssertionError(str(message))


def doc(path):
    return json.loads(path.read_bytes())


def month_child(root, installed_entry, fd, manifest, path_sha, mode):
    where=root/"month"
    config=where/"config.json"
    require("wave14-deploy-test-" in str(root) and doc(config)["scope"]=={"origin":"SYNTHETIC"},
            "SANDBOX_SCOPE_REQUIRED")
    if mode=="fallback":
        native=load("_original_standalone",installed_entry)
    else:
        binding=load("_deployment_candidate",installed_entry)
        if mode=="collision":
            sys.modules["pipeline"]=ModuleType("pipeline")
            try:
                binding.load_supervisor(manifest,path_sha)
            except ValueError as error:
                print(error)
                return 3
            raise AssertionError("Preloaded module conflict was not rejected")
        native=binding.load_supervisor(manifest,path_sha)
    private, _, nodes, _=native.load_plan(config,where/"policy.json",verify_inputs=True)
    require(private==where/"state","SANDBOX_PRIVATE_STATE_REQUIRED")
    node,=nodes.values()
    require(node["task"]["id"]==MONTH,"UNEXPECTED_SYNTHETIC_NODE")
    private.mkdir()
    control=where/"control"
    control.mkdir()
    native.HERE,native.ID,native.ATTEMPT=control,MONTH,1
    native.write_marker(control/"NATIVE_ORIGIN.json",{"label":native.__name__,"source":native.__file__})
    with (private/"scheduler.lock").open("xb") as local:
        fcntl.flock(local,fcntl.LOCK_EX)
        if mode=="fallback":
            native.phase(private,node,"compute",fd)
            checked=native.phase(private,node,"check",fd)
        else:
            options={"production_lease_fd":fd,"production_lease_path":root/"synthetic-production.lock"}
            native.phase(private,node,"compute",local.fileno(),**options)
            checked=native.phase(private,node,"check",local.fileno(),**options)
        output=native.checked_receipt(checked,node)
        native.write_marker(control/"CONTROL_VERIFIED.json",{"receipt":str(checked),"output_identity":output})
    return 0


def installed_synthetic(root, phase_mode, release, installed, kit):
    is_candidate=phase_mode=="installed"
    version="inherited-pair" if is_candidate else "legacy-serial"
    kit.configure(root,version,release)
    if is_candidate:
        entry=Path(installed["entry_path"])
        daily=entry.parent/"scheduler_v2/pipeline.py"
    else:
        entry=Path(release[version]["monthly_phase_supervisor"]["path"])
        daily=Path(release[version]["modules"]["pipeline.py"]["path"])
    shared=root/"synthetic-production.lock"
    report={}
    env=os.environ | {"PYTHONPATH":str(root/"decoy")}
    decoy=root/"decoy"
    decoy.mkdir()
    (decoy/"pipeline.py").write_text('raise RuntimeError("UNEXPECTED_FOREIGN_MODULE")\n')

    def launch(role, fd):
        if role=="month":
            argv=[sys.executable,"-I","-B",str(SELF),"month-child",str(root),str(entry),str(fd),
                  installed["manifest_sha256"],installed["path_binding_sha256"],phase_mode]
        else:
            folder=root/"daily"
            argv=[sys.executable,"-B",str(daily),"--config",str(folder/"config.json"),
                  "--policy",str(folder/"policy.json"),"run"]
            if is_candidate:
                argv+=["--production-lease-fd",str(fd),"--production-lease-path",str(shared)]
        with (root/role/"native.log").open("xb") as output:
            process=subprocess.Popen(argv,env=env,stdout=output,stderr=subprocess.STDOUT,
                                     pass_fds=(fd,),start_new_session=True,stdin=subprocess.DEVNULL)
        report[role]={"argv":argv,"pid":process.pid}
        return process

    with shared.open("rb") as lease:
        fcntl.flock(lease,fcntl.LOCK_EX)
        stages=[("month","daily")] if is_candidate else [("month",),("daily",)]
        holders={}
        active=[]
        try:
            for stage in stages:
                for role in stage:
                    holders[role]=launch(role,lease.fileno())
                started=kit.observed(root,holders,stage)
                require(kit.outsider(shared)=="DENIED","SHARED_LEASE_NOT_HELD")
                private={r:kit.outsider(root/r/"state/scheduler.lock") for r in stage}
                require(set(private.values())=={"DENIED"},"PRIVATE_LEASE_NOT_HELD")
                active.append({"roles":stage,"leaf":started,"private_probes":private})
                for role in stage:
                    kit.release_job(root,role)
                for role in stage:
                    rc=holders[role].wait(timeout=13)
                    report[role]["exit"]=rc
                    require(rc==0,(root/role/"native.log").read_text())
        finally:
            for role,child in holders.items():
                if child.poll() is None:
                    kit.release_job(root,role)
                    child.terminate()
                    child.wait(timeout=12)
    require(kit.outsider(shared)=="ACQUIRED","SANDBOX_LEASE_NOT_RELEASED")
    reads=kit.phase_proofs(root)
    origin=doc(root/"month/control/NATIVE_ORIGIN.json")
    expected=entry.parent/"tech265_capacity_native_run_v1/run_once.py" if is_candidate else entry
    require(Path(origin["source"]).resolve()==expected,"WRONG_STANDALONE_ORIGIN")
    return {"entry_points":report,"monthly_native_origin":origin,"observed":active,"all_native_phases":reads}


def main(zip_hash, manifest_hash, report):
    from deploy import VERSION, check_tree, signed_file, W13 as w13_digest

    require(report.parent==HERE and not report.exists(),"NEW_WAVE14_REPORT_REQUIRED")
    kit=load("_w13_fixture_package",W13/"acceptance.py")
    raw,pin=signed_file(W13/"RELEASE.json")
    require(pin["sha256"]==w13_digest,"WAVE13_EVIDENCE_CHANGED")
    release=json.loads(raw)
    originals=release["legacy-serial"]
    original_refs=[originals["monthly_phase_supervisor"],*originals["modules"].values()]

    def run_admin(args, expected):
        command=[sys.executable,"-B",str(HERE/"deploy.py"),*args]
        result=subprocess.run(command,capture_output=True,text=True,timeout=10)
        require(result.returncode==expected,result.stderr or result.stdout)
        return {"argv":command,"exit":result.returncode,
                "readback":json.loads(result.stdout if expected==0 else result.stderr)}

    def verify_command(entry, install, expected, path_sha=None):
        result=subprocess.run([sys.executable,"-I","-B",str(entry),"verify-runtime",
                               "--manifest-sha256",manifest_hash,"--path-sha256",path_sha or install["path_binding_sha256"]],
                              capture_output=True,text=True,timeout=6)
        require(result.returncode==expected,result.stderr or result.stdout)
        return {"exit":result.returncode,"readback":json.loads(result.stdout if expected==0 else result.stderr)}

    archive=report.with_suffix(".native")
    promote={}
    with TemporaryDirectory(prefix="wave14-deploy-test-",dir=HERE) as tmp:
        root=Path(tmp).resolve()
        parent=root/"versions"
        parent.mkdir()
        sibling=parent/"keep.txt"
        sibling.write_text("Existing unrelated file\n")
        sibling_before=signed_file(sibling)[1]
        install_args=["install","--parent",str(parent),"--manifest-sha256",manifest_hash,"--bundle-sha256"]
        promote["reject_wrong_bundle"]=run_admin(install_args+["0"*64],2)
        require(not (parent/VERSION).exists(),"BAD_ZIP_CREATED_SLOT")
        promote["install"]=run_admin(install_args+[zip_hash],0)
        stamp=promote["install"]["readback"]
        entry=Path(stamp["entry_path"])
        version_dir=entry.parent
        promote["same_slot_idempotent"]=run_admin(install_args+[zip_hash],0)
        require(promote["same_slot_idempotent"]["readback"]["status"]=="ALREADY_INSTALLED","IDEMPOTENT_INSTALL")
        promote["verify_runtime"]=verify_command(entry,stamp,0)
        promote["reject_path_pin"]=verify_command(entry,stamp,2,"0"*64)
        relocated=root/"relocated"/VERSION
        shutil.copytree(version_dir,relocated)
        promote["reject_copy_at_other_path"]=verify_command(relocated/"entry.py",stamp,2)
        require(promote["reject_copy_at_other_path"]["readback"]["reason"]=="INSTALLATION_BINDING_MISMATCH","RELOCATION_NOT_REFUSED")
        listing=check_tree(version_dir,manifest_hash,stamp["path_binding_sha256"])
        release_input=root/"install-fixture"
        release_input.mkdir()
        promote["while_installed"]=installed_synthetic(release_input,"installed",release,stamp,kit)

        childroot=root/"collision-fixture"
        childroot.mkdir()
        kit.configure(childroot,"inherited-pair",release)
        result=subprocess.run([sys.executable,"-I","-B",str(SELF),"month-child",str(childroot),str(entry),"-1",
                               manifest_hash,stamp["path_binding_sha256"],"collision"],capture_output=True,text=True,timeout=6)
        require(result.returncode==3 and "RUNTIME_MODULE_ALREADY_LOADED pipeline" in result.stdout,result.stderr)
        promote["reject_loading_into_foreign_runtime"]={"exit":result.returncode,"reason":result.stdout.strip()}
        require(not (childroot/"month/state/attempts").exists(),"MODULE_COLLISION_STARTED_NATIVE_WORK")

        unknown=version_dir/"unexpected.txt"
        unknown.write_text("outside the manifest\n")
        uninstall_args=["uninstall","--parent",str(parent),"--manifest-sha256",manifest_hash,
                        "--path-sha256",listing["path_binding_sha256"]]
        promote["reject_removal_of_untracked_member"]=run_admin(uninstall_args,2)
        require(unknown.read_text()=="outside the manifest\n","UNINSTALL_REMOVED_UNKNOWN_FILE")
        unknown.unlink()
        promote["uninstall"]=run_admin(uninstall_args,0)
        require(not entry.exists() and signed_file(sibling)[1]==sibling_before,"UNINSTALL_TOUCHED_OTHER_PATH")
        fallback=root/"fallback-fixture"
        fallback.mkdir()
        promote["after_uninstall_original_fallback"]=installed_synthetic(fallback,"fallback",release,stamp,kit)
        promote["reinstall"]=run_admin(install_args+[zip_hash],0)
        require(promote["reinstall"]["readback"]["path_binding_sha256"]==stamp["path_binding_sha256"],
                "REINSTALL_BINDING_CHANGED")
        promote["final_uninstall"]=run_admin(uninstall_args,0)
        require(not version_dir.exists() and all(signed_file(Path(i["path"]))[1]==i for i in original_refs),
                "ORIGINAL_RUNTIME_CHANGED")
        archive.mkdir()
        outputs=[]
        for fixture in (release_input,fallback):
            for source in sorted(fixture.rglob("*")):
                if not source.is_file():
                    continue
                key=source.relative_to(root)
                capture = source.name=="native.log" or "attempts" in key.parts or (
                    "control" in key.parts and source.suffix==".json")
                if capture:
                    target=archive/key
                    target.parent.mkdir(parents=True,exist_ok=True)
                    shutil.copyfile(source,target)
                    outputs.append({"original":str(source),"saved":signed_file(target)[1]})
    report.write_text(json.dumps({"status":"PASS_ISOLATED_INSTALL_UNINSTALL_AND_FALLBACK","runs":promote,
                                  "archived":outputs,"real_task_started":False},ensure_ascii=False,indent=2)+"\n")
    print(json.dumps(signed_file(report)[1],ensure_ascii=False))


if __name__ == "__main__":
    action,*args=sys.argv[1:]
    if action=="month-child":
        r,e,fd,manifest,path_sha,mode=args
        sys.exit(month_child(Path(r),Path(e),int(fd),manifest,path_sha,mode))
    else:
        require(action=="run","SELECT_RUN")
        main(args[0],args[1],Path(args[2]).resolve())
