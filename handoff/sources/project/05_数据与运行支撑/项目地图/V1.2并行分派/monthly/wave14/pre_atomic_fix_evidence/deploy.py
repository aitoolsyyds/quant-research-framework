"""Build and install only the approved standalone release into a Wave 14 version slot."""
import argparse
import fcntl
from hashlib import sha256
import io
import json
from pathlib import Path
import shutil
import sys
from zipfile import ZIP_DEFLATED, ZipFile

from release_entry import (CONTROLS, MANIFEST, MEMBERS, STAMP, SUPERVISOR, VERSION, check_tree,
                           encoded, path_signature, require, signed_file, verified)

HERE = Path(__file__).resolve().parent
BUNDLE = HERE / f"{VERSION}.zip"
W13 = "859166a571b7afa79874048b1f356322e5267cedf4901625448f15763f542348"
W12 = "5f0dffa25c68e2d622e6a34421b0eb7a4cad213bb0ee98f184e760e012faf488"
W10 = "d5caea97368a09b1211a1146872d726e72caa07737521d5bbda8e3aa1aa1187b"
RECOVERY = "8611429bda03d448b04c4c7cd5b5be49f105714d791f0bc3ff6c08a3fc66d3da"


def document(path, digest):
    data, signature = signed_file(path)
    require(signature["sha256"] == digest, f"RELEASE_SOURCE_DRIFT {path}")
    return json.loads(data), signature


def build():
    month = HERE.parent
    lanes = month.parent
    release, release_pin = document(month/"wave13/RELEASE.json",W13)
    prior, prior_pin = document(month/"wave12/REAL_CONTROL_IDENTITIES_READBACK_2.json",W12)
    control, control_pin = document(month/"wave10/RESULT.json",W10)
    m, d = prior["monthly"], prior["daily"]
    reg = json.loads(verified(d["registration"]))
    require(control["exact_isolated_node"] == m["registered_isolated_node"],"MONTHLY_CATALOG_DRIFT")
    _, recovery = signed_file(month/"wave10/recovery.py")
    require(recovery["sha256"] == RECOVERY,"ORIGINAL_RECOVERY_DRIFT")
    bundle_controls = {
        "project_root":str(HERE.parents[4]),
        "monthly":{"wave10_result":control_pin,"node":control["exact_isolated_node"],
                   "selection":control["ready_only_preflight"],"adapter":control["isolated_entry"],
                   "recovery":recovery,"preflight_exit":control["commands"]["preflight_exit"],
                   "original_code_release":m["previous_release"],"original_code_pins":m["code_pin_chain"],
                   "year_readset":m["year_readset"],"identity":m["runtime_task_identity"],
                   "legacy_command":control["commands"]["once_predecessors_have_passed"]},
        "daily":{"registration":d["registration"],"dry_run_log":d["native_plan_log"],"dry_run_exit":d["native_plan_exit"],
                 "control_identity":d["registered_control_plan_task_identity"],"scope_identity":d["scope_identity"],
                 "entry":reg["entry"],"policy":d["policy"],"provisional_config":d["provisional_config"],
                 "original_code_pins":d["code_pin_chain"],"board_root":reg["board_root"]},
        "lock":{"path":str(lanes/"v12-heavy.lock"),
                "fiscal_identity":str(lanes/"fiscal/wave11/run-001/compute.identity.json"),
                "fiscal_admission":str(lanes/"fiscal/wave11/run-001/admission.json")},
    }
    versioned = release["inherited-pair"]
    content = {f"scheduler_v2/{k}":verified(v) for k,v in versioned["modules"].items()}
    content |= {"entry.py":signed_file(HERE/"release_entry.py")[0], CONTROLS:encoded(bundle_controls),
                SUPERVISOR:verified(versioned["monthly_phase_supervisor"])}
    require(set(content) == MEMBERS,"UNEXPECTED_BUILD_MEMBERS")
    manifest = {"version":VERSION,"upstream_release":release_pin,"approved_control_observation":prior_pin,
                "original_fallback_supervisor":release["legacy-serial"]["monthly_phase_supervisor"],
                "files":{k:{"sha256":sha256(v).hexdigest(),"bytes":len(v)} for k,v in content.items()}}
    manifest_bytes = encoded(manifest)
    content[MANIFEST] = manifest_bytes
    with BUNDLE.open("xb") as file:
        with ZipFile(file,"w",compression=ZIP_DEFLATED) as package:
            for name, blob in sorted(content.items()):
                info=__import__("zipfile").ZipInfo(name)
                info.external_attr=0o100644<<16
                package.writestr(info,blob,compress_type=ZIP_DEFLATED)
    return {"bundle":signed_file(BUNDLE)[1],"manifest_sha256":sha256(manifest_bytes).hexdigest()}


def unpack(expected_zip, expected_manifest):
    data, pin = signed_file(BUNDLE)
    require(pin["sha256"] == expected_zip,"BUNDLE_SHA256_MISMATCH")
    with ZipFile(io.BytesIO(data)) as archive:
        files=archive.infolist()
        require(len(files) == len(MEMBERS)+1 and set(f.filename for f in files) == MEMBERS | {MANIFEST},
                "UNEXPECTED_ARCHIVE_MEMBER")
        require(all(f.file_size <= (1<<20) for f in files),"ARCHIVE_MEMBER_TOO_LARGE")
        blobs={f.filename:archive.read(f) for f in files}
    require(sha256(blobs[MANIFEST]).hexdigest() == expected_manifest,"MANIFEST_SHA256_MISMATCH")
    row=json.loads(blobs[MANIFEST])
    require(row["version"] == VERSION and set(row["files"]) == MEMBERS,"WRONG_PACKAGE_LAYOUT")
    require(all(row["files"][p] == {"sha256":sha256(blobs[p]).hexdigest(),"bytes":len(blobs[p])} for p in MEMBERS),
            "ARCHIVE_MEMBER_HASH_MISMATCH")
    return blobs


def slot(parent):
    require(parent.is_absolute() and parent.resolve() == parent and parent.is_dir() and HERE in parent.parents,
            "INSTALL_PARENT_MUST_BE_ISOLATED_INSIDE_WAVE14")
    return parent / VERSION


def install(parent, zip_sha, manifest_sha):
    root=slot(parent)
    blobs=unpack(zip_sha,manifest_sha)
    with (parent/f".{VERSION}.install.lock").open("a+b") as mutex:
        fcntl.flock(mutex,fcntl.LOCK_EX)
        if root.exists() or root.is_symlink():
            return check_tree(root,manifest_sha) | {"status":"ALREADY_INSTALLED"}
        root.mkdir()
        try:
            for name, content in blobs.items():
                target=root/name
                target.parent.mkdir(parents=True,exist_ok=True)
                with target.open("xb") as stream:
                    stream.write(content)
            stamp={"version":VERSION,"entry_path":str(root/"entry.py"),"root_path":str(root),
                   "path_binding_sha256":path_signature(root,root/"entry.py",manifest_sha),"manifest_sha256":manifest_sha}
            with (root/STAMP).open("xb") as stream:
                stream.write(encoded(stamp))
            return check_tree(root,manifest_sha) | {"status":"INSTALLED_ISOLATED_VERSION"}
        except BaseException:
            shutil.rmtree(root)
            raise


def uninstall(parent, manifest_sha, path_sha):
    root=slot(parent)
    with (parent/f".{VERSION}.install.lock").open("a+b") as mutex:
        fcntl.flock(mutex,fcntl.LOCK_EX)
        stamp=check_tree(root,manifest_sha,path_sha)
        shutil.rmtree(root)
    return stamp | {"status":"UNINSTALLED_ISOLATED_VERSION"}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="action",required=True)
    sub.add_parser("build")
    for action in ("install","uninstall"):
        option=sub.add_parser(action)
        option.add_argument("--parent",required=True,type=Path)
        option.add_argument("--manifest-sha256",required=True)
        option.add_argument("--"+("bundle" if action=="install" else "path")+"-sha256",required=True)
    args=parser.parse_args()
    if args.action=="build":
        result=build()
    elif args.action=="install":
        result=install(args.parent,args.bundle_sha256,args.manifest_sha256)
    else:
        result=uninstall(args.parent,args.manifest_sha256,args.path_sha256)
    print(json.dumps(result,ensure_ascii=False))


if __name__=="__main__":
    try:
        main()
    except (ValueError,OSError) as error:
        print(json.dumps({"status":"REFUSED","reason":str(error)},ensure_ascii=False),file=sys.stderr)
        sys.exit(2)
