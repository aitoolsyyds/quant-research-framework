"""Bounded, resumable private restore of the sealed TECH265 archive."""
import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import probe

PACK_HOME = HERE.parent / "pack-buhwsv7i"
ARCHIVE = PACK_HOME / "zstd19-long25.zst"
ARCHIVE_SHA = "ea0a015f16558fd2457099490ba80e8b68211261c1a6dc3fc7ff8d215a23f7bc"
REPORT = PACK_HOME / "RESULT.json"
REPORT_SHA = "4ff9c400dada0d106c9a5eb6dfecb61e5ae2da86af09336eab39d0a88ee2e0fa"
PROBE_SHA = "4f421ad01f987665b4cd0832f4584fb9ebdce81a9e09fb65e0a1703f2e60f702"
ORIGINAL_READER_PINS = {
    probe.CODEC: "b57d84579b85fb7cbdcaaecdcd45417829256021f8ff99f61e13f7d32822e30e",
    probe.ORIGINAL / "compact.py": "7786571189dbb84aa8d539f231dc0b5623408f5a3e58eaf9f3ff91da2397942e",
    probe.WIRE / "wire_book.py": "dfc1d3fa4dbb7c9c331bc285e6868304a911b4868859162c189a45c5d77bbefa",
}
JOBS = HERE / "jobs"
SCHEMA = "TECH265_PRIVATE_COLD_RESTORE_V1"
DISPOSING = None
require = probe.require


def pin(path):
    raw = probe.read(path)
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def file_fields(pin):
    return {key: pin[key] for key in ("bytes", "sha256")}


def json_file(path):
    return probe.document(path)


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def immutable(path, value):
    if path.is_file():
        require(json_file(path) == value, "RESTORE_OWNED_RECEIPT_DRIFT:" + path.name)
    else:
        raw = (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
        put(path, raw)
    return pin(path)


def put(path, data):
    require(path.resolve() == path and path.is_relative_to(HERE), "RESTORE_PRIVATE_WRITE_ONLY")
    scratch = path.with_name(path.name + ".pending")
    if scratch.exists() or scratch.is_symlink():
        require(scratch.is_file() and not scratch.is_symlink(), "RESTORE_PENDING_NOT_A_PLAIN_PRIVATE_FILE")
        scratch.unlink()
    with scratch.open("xb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())
    try:
        # Never replace a committed destination, even after a partial restart.
        os.link(scratch, path, follow_symlinks=False)
        fsync_dir(path.parent)
    finally:
        scratch.unlink()
        fsync_dir(path.parent)


def gate(archive):
    readable = {REPORT, ARCHIVE, archive, Path(probe.__file__).resolve()}
    def audit(event, args):
        if event.startswith("socket."):
            raise PermissionError("RESTORE_OFFLINE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            supplied = Path(os.fsdecode(args[0]))
            # shutil.rmtree uses private dir_fd-relative traversal. Python's
            # audit event omits that descriptor; only the scoped call permits it.
            if DISPOSING is not None and not supplied.is_absolute() and ".." not in supplied.parts:
                return
            path = supplied.resolve()
            if not path.is_relative_to(probe.PROJECT) or path.is_relative_to(HERE):
                return
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
                raise PermissionError("RESTORE_REFUSES_PROJECT_OUTPUT_WRITE")
            if path not in readable and path.suffix not in {".py", ".pyc"}:
                raise PermissionError("RESTORE_REFUSES_ORIGINAL_BODY_OR_LOCK:" + str(path))
    sys.addaudithook(audit)


def original_sources():
    actual = [pin(path) for path in ORIGINAL_READER_PINS]
    require(all(row["sha256"] == ORIGINAL_READER_PINS[Path(row["path"])] for row in actual),
            "RESTORE_ORIGINAL_C140_CUSTODY_SOURCE_DRIFT")
    return actual


def package(source):
    require(source == ARCHIVE or source.is_relative_to(HERE / "fixtures"), "RESTORE_EXACT_ARCHIVE_PATH_REQUIRED")
    ref = pin(source)
    require(ref["sha256"] == ARCHIVE_SHA, "RESTORE_ARCHIVE_SHA_MISMATCH")
    proof = pin(REPORT)
    require(proof["sha256"] == REPORT_SHA and pin(Path(probe.__file__).resolve())["sha256"] == PROBE_SHA,
            "RESTORE_SEALED_ORIGINAL_PROBE_DRIFT")
    original_sources()
    return ref, proof, json_file(REPORT)


def job_path(name):
    require(isinstance(name, str) and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,47}", name),
            "RESTORE_TARGET_MUST_BE_PRIVATE_JOB_NAME")
    job = JOBS / name
    require(JOBS.resolve() == JOBS and job.resolve() == job, "RESTORE_REFUSES_SYMLINK_OR_SOURCE_TARGET")
    return job


@contextmanager
def private_mutex(job):
    path = job / "private.mutex"
    require(path.is_relative_to(JOBS) and path.resolve() == path and job.stat().st_dev == HERE.stat().st_dev,
            "RESTORE_PRIVATE_MUTEX_ONLY")
    with os.fdopen(os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), "rb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise ValueError("RESTORE_PRIVATE_JOB_BUSY") from error
        yield


def binding(job, archive, proof):
    return {"schema": SCHEMA, "job": job.name, "private_root": str(job), "archive": archive,
            "source_archive_observation": proof, "final_content_root": str(job / "content")}


def clean_name(value):
    path = PurePosixPath(value)
    require(path.parts and not path.is_absolute() and all(part not in (".", "..") for part in path.parts)
            and value == path.as_posix(), "RESTORE_INVALID_MEMBER_RELATIVE_PATH")
    return path


def validate_mapping(manifest, report, root):
    require(manifest["format"] == "TECH265-PACK-V1" and manifest["scopes"] == report["scopes"]
            and len(manifest["members"]) == report["source"]["files"], "RESTORE_WRONG_SEALED_SCOPE_OR_MEMBER_CARDINALITY")
    origins = {r["label"]: Path(r["original_root"]) for r in manifest["scopes"]}
    require(len(origins) == len(set(origins.values())) == len(manifest["scopes"]), "RESTORE_UNIQUE_LOGICAL_SCOPE_REQUIRED")
    translated = {}
    for name, item in manifest["members"].items():
        rel = clean_name(name)
        logical = Path(item["original"])
        require(len(rel.parts) >= 2 and rel.parts[0] in origins and logical == origins[rel.parts[0]].joinpath(*rel.parts[1:])
                and logical.is_relative_to(probe.FACTOR) and logical not in translated,
                "RESTORE_EXACT_ORIGINAL_ABSOLUTE_OWNER_MAPPING_REQUIRED")
        physical = root.joinpath(*rel.parts)
        require(physical.resolve() == physical and physical.is_relative_to(root) and logical != physical,
                "RESTORE_LOGICAL_PHYSICAL_ROOT_COLLISION")
        translated[logical] = physical
    return translated


def validate_tree(manifest, root, complete):
    require(root.is_dir() and root.resolve() == root, "RESTORE_EXPECTED_PRIVATE_CONTENT_ROOT")
    allowed = manifest["members"]
    directories = {str(parent) for name in allowed for parent in PurePosixPath(name).parents}
    pending = set()
    seen = set()
    device = HERE.stat().st_dev
    require(root.stat().st_dev == device, "RESTORE_PRIVATE_TREE_WRONG_VOLUME")
    for path in root.rglob("*"):
        rel = path.relative_to(root).as_posix()
        require(not path.is_symlink() and path.lstat().st_dev == device, "RESTORE_PRIVATE_TREE_SYMLINK_OR_VOLUME_DRIFT")
        if path.is_dir():
            require(rel in directories, "RESTORE_UNBOUND_PRIVATE_DIRECTORY")
        elif rel.endswith(".pending") and not complete:
            require(rel.removesuffix(".pending") in allowed and path.is_file(), "RESTORE_UNBOUND_PRIVATE_PENDING")
            pending.add(rel)
        else:
            require(rel in allowed and path.is_file(), "RESTORE_UNBOUND_PRIVATE_MEMBER")
            probe.read(path, allowed[rel])
            seen.add(rel)
    if complete:
        require(seen == set(allowed), "RESTORE_PRIVATE_TREE_MISSING_MEMBER")
    return seen, pending


def install(manifest, input_root, staging):
    staging.mkdir(exist_ok=True)
    prior, pending = validate_tree(manifest, staging, complete=False)
    for rel in pending:
        # These are only scratch names generated by put(); committed files are untouched.
        (staging / rel).unlink()
        fsync_dir((staging / rel).parent)
    wrote = 0
    for rel, item in manifest["members"].items():
        if rel in prior:
            continue
        output = staging / rel
        output.parent.mkdir(parents=True, exist_ok=True)
        put(output, probe.read(input_root / rel, item))
        wrote += 1
        if os.environ.get("TECH265_PRIVATE_RESTORE_INTERRUPT_AFTER") == str(wrote):
            os._exit(79)
    validate_tree(manifest, staging, complete=True)
    return {"committed_members_reused": len(prior), "newly_materialized_members": wrote, "abandoned_private_scratch_removed": len(pending)}


def verified_manifest(job, mark, report):
    manifest_ref = mark["manifest"]
    manifest_path = job / "PACK_MANIFEST.json"
    require(pin(manifest_path) == manifest_ref, "RESTORE_MANIFEST_DRIFT")
    index = json_file(manifest_path)
    validate_mapping(index, report, job / "content")
    return index


def terminal(job, record, report, *, existing):
    mark = json_file(job / "C140_VERIFIED.json")
    require(mark["binding"] == pin(job / "BINDING.json"), "RESTORE_C140_ORIGINAL_BINDING_DRIFT")
    manifest = verified_manifest(job, mark, report)
    content, stage = job / "content", job / "staged"
    if stage.exists():
        require(not content.exists() and not existing, "RESTORE_STAGE_AND_PUBLISHED_BOTH_EXIST")
        validate_tree(manifest, stage, complete=True)
        stage.rename(content)
        fsync_dir(job)
    validate_tree(manifest, content, complete=True)
    body = {"status": "TECH265_PRIVATE_COLD_RESTORED_C140_READBACK", "binding": pin(job / "BINDING.json"),
            "manifest": mark["manifest"], "c140_verified": pin(job / "C140_VERIFIED.json"),
            "proof": mark["proof"], "resume_files": mark["resume_files"], "logical_roots": mark["logical_roots"],
            "physical_restore_root": str(content), "original_payload_writes": 0, "production_lock_opened": False}
    require(record["archive"] == json_file(job / "BINDING.json")["archive"], "RESTORE_EXISTING_ARCHIVE_DRIFT")
    return immutable(job / "COMPLETE.json", body)


def remove_private_tree(root):
    require(root.is_relative_to(JOBS) and root.resolve() == root and root.is_dir()
            and root.name in {"unpack-work", "content"} and (root.parent / "BINDING.json").is_file(),
            "RESTORE_PRIVATE_DISPOSAL_ONLY")
    device = HERE.stat().st_dev
    require(root.stat().st_dev == device and all(path.lstat().st_dev == device for path in root.rglob("*")),
            "RESTORE_PRIVATE_DISPOSAL_WRONG_VOLUME")
    global DISPOSING
    require(DISPOSING is None and shutil.rmtree.avoids_symlink_attacks, "RESTORE_SAFE_FD_SCOPED_DISPOSAL_REQUIRED")
    DISPOSING = root
    try:
        shutil.rmtree(root)
    finally:
        DISPOSING = None
    fsync_dir(root.parent)


def action(mode, job, source, archive_ref, proof, report, expected_receipt):
    wanted = binding(job, archive_ref, proof)
    if mode == "restore":
        JOBS.mkdir(exist_ok=True)
        require(not job.exists(), "RESTORE_TARGET_ALREADY_EXISTS_USE_RESUME")
        job.mkdir(mode=0o700)
        fsync_dir(JOBS)
    else:
        require(job.is_dir(), "RESTORE_PRIVATE_JOB_NOT_FOUND")
    with private_mutex(job):
        if mode == "restore":
            immutable(job / "BINDING.json", wanted)
        else:
            require(json_file(job / "BINDING.json") == wanted, "RESTORE_EXISTING_PRIVATE_JOB_BINDING_DRIFT")
        if mode == "cleanup":
            complete = pin(job / "COMPLETE.json")
            require(expected_receipt == complete["sha256"], "RESTORE_CLEANUP_REQUIRES_EXACT_TERMINAL_PIN")
            if (job / "CLEANED.json").is_file():
                return {"status": "RESTORE_ALREADY_CLEANED", "receipt": pin(job / "CLEANED.json")}
            cleanup, content = job / "CLEANUP_INTENT.json", job / "content"
            intent = {"terminal": complete, "owned_content": str(content)}
            if cleanup.is_file():
                require(json_file(cleanup) == intent, "RESTORE_PRIVATE_CLEANUP_INTENT_DRIFT")
                proof_of_content = verified_manifest(job, json_file(job / "C140_VERIFIED.json"), report)
                if content.exists():
                    _, pending = validate_tree(proof_of_content, content, complete=False)
                    require(not pending, "RESTORE_PRIVATE_CLEANUP_PENDING_DRIFT")
            else:
                terminal(job, wanted, report, existing=True)
                immutable(cleanup, intent)
            if content.exists():
                remove_private_tree(content)
            return {"status": "RESTORE_PRIVATE_CONTENT_CLEANED", "receipt": immutable(job / "CLEANED.json",
                    {"terminal": complete, "owned_content_removed": str(job / "content"),
                     "original_archive": archive_ref, "original_payload_writes": 0})}
        require(not (job / "CLEANED.json").exists(), "RESTORE_ALREADY_CLEANED_USE_NEW_JOB")
        existing = (job / "COMPLETE.json").exists()
        if existing or (job / "C140_VERIFIED.json").is_file():
            return {"status": "RESTORE_ALREADY_PUBLISHED" if existing else "RESTORE_PRIVATE_PUBLICATION_RECOVERED",
                    "receipt": terminal(job, wanted, report, existing=existing)}
        require(not (job / "content").exists(), "RESTORE_UNSEALED_PUBLISHED_DIRECTORY_PRESERVE")
        stage = job / "staged"
        unpack = job / "unpack-work"
        if unpack.exists():
            # An interrupted decompressor can leave a disposable private tree.
            remove_private_tree(unpack)
        manifest = probe.decompress(source, unpack)
        require(pin(source) == archive_ref, "RESTORE_ARCHIVE_MOVED_DURING_DECODE")
        validate_mapping(manifest, report, stage)
        save_ref = immutable(job / "PACK_MANIFEST.json", manifest)
        counters = install(manifest, unpack, stage)
        remove_private_tree(unpack)
        start = time.monotonic()
        checked = probe.original_reader(manifest, stage)
        require(checked == report["original_reader"], "RESTORE_EXACT_ORIGINAL_C140_REPORT_REQUIRED")
        original_sources()
        require(pin(source) == archive_ref, "RESTORE_ARCHIVE_MOVED_DURING_C140_READBACK")
        immutable(job / "C140_VERIFIED.json",
                  {"binding": pin(job / "BINDING.json"), "manifest": save_ref, "proof": checked, "resume_files": counters,
                   "logical_roots": {row["label"]: row["original_root"] for row in manifest["scopes"]},
                   "physical_staging_root": str(stage), "c140_seconds": time.monotonic() - start})
        return {"status": "RESTORE_PRIVATE_C140_VERIFIED", "receipt": terminal(job, wanted, report, existing=False)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("restore", "resume", "cleanup"))
    parser.add_argument("job")
    parser.add_argument("--archive", type=Path, default=ARCHIVE)
    parser.add_argument("--expected-receipt")
    args = parser.parse_args()
    job = job_path(args.job)
    source = args.archive.absolute()
    require(source.resolve() == source, "RESTORE_EXACT_ARCHIVE_PATH_REQUIRED")
    gate(source)
    archive, proof, report = package(source)
    return action(args.mode, job, source, archive, proof, report, args.expected_receipt)


if __name__ == "__main__":
    try:
        print(json.dumps(main(), ensure_ascii=False))
    except (AssertionError, KeyError, OSError, RuntimeError, TypeError, ValueError) as error:
        print(json.dumps({"status": "RESTORE_REFUSED_PRESERVE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
