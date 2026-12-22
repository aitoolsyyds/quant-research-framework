"""Restore a sealed expanded TECH265 frame bundle to a new private logical address."""
import argparse
from contextlib import contextmanager
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import re
import resource
import stat
import struct
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
EXPANDED = HERE.parent
PACK = EXPANDED.parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
JOBS = HERE / "jobs"
INCOMING = HERE / "incoming"
VETTED = {
    EXPANDED / "SEALED_READBACK.json": "b973c43a7c286ef034215913d3d6e27661d4495ddd57c75d362742d7bad013fc",
    EXPANDED / "BOUNDED_BUNDLES_SUMMARY.json": "02ccdc9d7956a5e238c34ccc7bd25a12b8729b3dcad25c47e4b80e9478adf4b5",
    EXPANDED / "SELECTION.json": "467c1b44489ca55a327dc9b3eaf7915f5179d6589ce39065d0d4dfeec0769e06",
    EXPANDED / "measure.py": "b08ac7afb2c9410e7b51b9fc684f2d85f79d0de1820c9be9f78f92c7d05981d0",
    EXPANDED / "frame_repack_initial.py": "096f354da2f3fbabd7b6c87b15e16a26bcf5dd5a23f5db68fa9e5b0e72191600",
    PACK / "cold_restore_candidate/cold_restore.py": "1df5e9a2b28873e03a88c38c733c055706fb2d25bde6b4a75d7897a876d866c6",
    PACK / "probe.py": "4f421ad01f987665b4cd0832f4584fb9ebdce81a9e09fb65e0a1703f2e60f702",
}
BUNDLES = {"bundle-1": ["2010-109505", "2024-641950"], "bundle-2": ["2013-193836", "2012-188076"]}
C140_UPSTREAM = {
    "A_月度61无损存储校准_v71/codec.py": "27b813f19f62cf3bf50e87cf83500169f06b4a00aada2d533a6b7aff6e9b7fe1",
    "D_财报共享依赖列式存储校准_v107/fiscal_codec.py": "15ff8e5be0e9cdf5e76b4e0e33ee2c957dfbe761bdf9f7501b1f87fc96db9ebc",
    "A_正式月度61网格与列式原型_v66/compact_codec.py": "06d72c319a5d9eb774be3461b6d316d605f90e0bc78b41bc4da5db0747ba1dff",
}
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
OUTPUT = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
WRITER_ACTIVE = False


def need(ok, detail):
    if not ok:
        raise ValueError(detail)


def digest(data):
    return sha256(data).hexdigest()


def pin(path):
    need(path.is_file() and path.resolve() == path, "RESTORE_REFUSES_NONCANONICAL_FILE:" + str(path))
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": digest(raw)}


def exact(ref, path=None):
    path = Path(ref["path"]) if path is None else path
    need(pin(path) == (ref | {"path": str(path)}), "SEALED_FILE_SHA_MISMATCH:" + str(path))
    return json.loads(path.read_bytes())


def need_device(path, expected):
    info = path.lstat()
    need(info.st_dev == expected, "RESTORE_WRONG_DEVICE")
    return info


def target(raw, expected):
    path = Path(raw)
    need(raw == path.as_posix() and path.is_absolute() and ".." not in PurePosixPath(raw).parts
         and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", path.name) is not None,
         "RESTORE_TARGET_MUST_BE_EXACT_ABSOLUTE_PRIVATE_PATH")
    need(path.parent == JOBS and JOBS.resolve() == JOBS and path.resolve() == path
         and not path.is_symlink(), "RESTORE_REFUSES_SYMLINK_OR_NONPRIVATE_TARGET")
    need_device(JOBS, expected)
    need(not os.path.lexists(path), "RESTORE_TARGET_ALREADY_EXISTS")
    return path


def preflight(label, archive_override, expected_sha):
    refs = [pin(path) for path in VETTED]
    need(all(ref["sha256"] == VETTED[Path(ref["path"])] for ref in refs), "SEALED_INPUT_OR_READER_DRIFT")
    prog = exact(next(r for r in refs if r["path"].endswith("/SELECTION.json")))
    storage = exact(next(r for r in refs if r["path"].endswith("/BOUNDED_BUNDLES_SUMMARY.json")))
    seal = exact(next(r for r in refs if r["path"].endswith("/SEALED_READBACK.json")))
    info, = (r for r in storage["bounded_bundles"] if r["label"] == label)
    archive_ref = info["archives"]["frame"]["archive_ref"]
    sealed_wait, = (r for r in seal["actual_observations"] if r["label"] == label)
    wait = exact(sealed_wait["wait"])
    launch = exact(sealed_wait["launch"])
    need(wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["exit_code"] == 0 and launch["pid"] == wait["pid"]
         and archive_ref["sha256"] == expected_sha, "RESTORE_EXACT_ARCHIVE_SHA_REQUIRED")
    one = Path(archive_ref["path"]) if archive_override is None else Path(archive_override)
    if archive_override is not None:
        need(one.as_posix() == archive_override and one.parent == INCOMING and one.resolve() == one
             and one.suffix == ".zst", "RESTORE_REFUSES_NONPRIVATE_INTAKE")
    need(one.resolve() == one and one.is_file() and not one.is_symlink(), "RESTORE_REFUSES_SYMLINK_ARCHIVE")
    scopes, sources = [], {}
    for label_scope in BUNDLES[label]:
        selected, = (s for s in prog["scopes"] if s["label"] == label_scope)
        for phase in [*selected["a"], selected["b"]]:
            own = exact(phase["wait"])
            started = exact(phase["launch"])
            need(own["source"] == "OWN_SUBPROCESS_WAIT" and own["native_exit"] == 0
                 and own["pid"] == started["pid"] == phase["pid"], "PREEXISTING_NATIVE_A_B_REQUIRED")
        scopes.append({k: selected[k] for k in ("label", "keys", "year", "native", "blocks", "original_root")})
        sources.update(selected["members"])
    count = sum(s["keys"] for s in scopes)
    need(count == info["keys"] and len(sources) == info["archives"]["frame"]["members_restored_sha256"],
         "SEALED_BUNDLE_COVERAGE_MISMATCH")
    manifest = {"format": "TECH265-PACK-V1", "scopes": scopes, "members": {
        name: {"original": r["path"], "bytes": r["bytes"], "sha256": r["sha256"]} for name, r in sources.items()}}
    return one, archive_ref, info, manifest, refs


def load_compatible():
    sys.path.insert(0, str(EXPANDED))
    import measure
    spec = importlib.util.spec_from_file_location("_approved_private_cold_reader", PACK / "cold_restore_candidate/cold_restore.py")
    cold = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cold)
    _, codecs = measure.original_frame_scan(measure.INITIAL.read_bytes())
    return cold, measure, codecs


def archive_handle(path, expected):
    fp = os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb")
    try:
        before = os.fstat(fp.fileno())
        need(stat.S_ISREG(before.st_mode) and before.st_size == expected["bytes"] and before.st_size < 20 << 20,
             "ARCHIVE_BYTES_OR_SHA_MISMATCH")
        need(digest(fp.read()) == expected["sha256"], "ARCHIVE_BYTES_OR_SHA_MISMATCH")
        fp.seek(0)
        return fp, before
    except BaseException:
        fp.close()
        raise


def boundary(destination, source, code_roots, code_files, zstd):
    def audit(event, args):
        if event.startswith("socket.") or event in ("fcntl.lockf", "fcntl.flock"):
            raise PermissionError("RESTORE_OFFLINE_NO_PRODUCTION_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            given = Path(os.fsdecode(args[0]))
            mods = args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            if not given.is_absolute():
                need(WRITER_ACTIVE and given.name == str(given), "ONLY_ANCHORED_RELATIVE_RESTORE_OPEN")
                return
            p = given.resolve()
            need(not mods and not p.name.endswith(".lock"), "NO_NONANCHORED_WRITES_OR_LEASE")
            if p.is_relative_to(PROJECT):
                need(p.is_relative_to(destination) or p == source or p in code_files or
                     (p.suffix in (".py", ".pyc") and any(p.is_relative_to(root) for root in code_roots)),
                     "RESTORE_REFUSES_ORIGINAL_BODY:" + str(p))
        if event == "os.mkdir":
            need(WRITER_ACTIVE and not Path(os.fsdecode(args[0])).is_absolute(), "ONLY_ANCHORED_PRIVATE_MKDIR")
        if event in ("os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link"):
            raise PermissionError("RESTORE_FORBIDS_DELETE_RENAME_AND_LINK")
        if event == "subprocess.Popen":
            need(args[0] == zstd and args[1] == [zstd, "-q", "-dc", "-"], "ONLY_ZSTD_FOR_PINNED_ARCHIVE_FD")
    sys.addaudithook(audit)


@contextmanager
def writing():
    global WRITER_ACTIVE
    need(not WRITER_ACTIVE, "RESTORE_HAS_ONE_WRITER")
    WRITER_ACTIVE = True
    try:
        yield
    finally:
        WRITER_ACTIVE = False


@contextmanager
def directory(parentfd, name, device, *, fresh=False):
    with writing():
        try:
            os.mkdir(name, mode=0o700, dir_fd=parentfd)
        except FileExistsError:
            need(not fresh, "RESTORE_TARGET_ALREADY_EXISTS")
        fd = os.open(name, DIRECTORY, dir_fd=parentfd)
    try:
        need(os.fstat(fd).st_dev == device, "RESTORE_PRIVATE_CHILD_WRONG_DEVICE")
        yield fd
        os.fsync(fd)
    finally:
        os.close(fd)


def put(fd, name, pieces):
    with writing():
        out = os.open(name, OUTPUT, 0o600, dir_fd=fd)
    with os.fdopen(out, "wb") as target_file:
        for piece in pieces:
            target_file.write(piece)
        target_file.flush()
        os.fsync(target_file.fileno())


def write_member(fd, pieces, payload, device):
    if len(pieces) == 1:
        put(fd, pieces[0], payload)
    else:
        with directory(fd, pieces[0], device) as sub:
            write_member(sub, pieces[1:], payload, device)


def load_bundle(source, manifest, measure, codecs):
    with subprocess.Popen([measure.ZSTD, "-q", "-dc", "-"], stdin=source,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        wire = proc.stdout
        need(wire.read(len(measure.MAGIC)) == measure.MAGIC, "RESTORE_EXPANDED_FRAME_FORMAT")
        n, = struct.unpack(">I", wire.read(4))
        need(0 < n < measure.INDEX_LIMIT, "RESTORE_FRAME_INDEX_CAP")
        header = json.loads(wire.read(n))
        need(header["mode"] == "frame" and header["pyarrow"] == measure.pa.__version__
             and header["selection_sha256"] == measure.SELECTION_SHA
             and header["members"].keys() == manifest["members"].keys()
             and sum(s for _, s in header["segments"]) <= measure.CAP,
             "RESTORE_FRAME_ARCHIVE_NOT_EXACT_FROZEN_MEMBERS")
        for label, (size, digest_value, logical, fragments) in header["members"].items():
            need(manifest["members"][label] == {"original": logical, "bytes": size, "sha256": digest_value}
                 and all(type(i) is int and 0 <= i < len(header["segments"]) for i in fragments),
                 "RESTORE_FROZEN_LOGICAL_PATH_OR_SHA_DRIFT")
        segments = []
        for level, size in header["segments"]:
            need(level in (0, 1, 6) and type(size) is int and 0 < size <= measure.CAP, "RESTORE_BAD_ZSTD_FRAME")
            data = wire.read(size)
            need(len(data) == size, "RESTORE_TRUNCATED_ZSTD_FRAME")
            segments.append(codecs[level].compress(data).to_pybytes() if level else data)
        need(wire.read(1) == b"" and proc.wait(timeout=30) == 0 and not proc.stderr.read(), "RESTORE_ZSTD_REAL_EXIT")
    return header, segments


def restore(args):
    began = time.monotonic()
    want = JOBS.stat().st_dev if args.expected_device is None else args.expected_device
    dest = target(args.destination, want)
    source, ref, baseline, manifest, approvals = preflight(args.bundle, args.intake, args.expect_sha256)
    cold, measure, codecs = load_compatible()
    original_code = cold.original_sources()
    root = dest / "content"
    mapping = cold.validate_mapping(manifest, {"scopes": manifest["scopes"], "source": {"files": len(manifest["members"])}}, root)
    archive, before = archive_handle(source, ref)
    reader = cold.probe
    code_roots = (PACK, reader.ORIGINAL, reader.WIRE, reader.CODEC.parent, PROJECT / ".venv-qlib")
    upstream = [pin(reader.CODEC.parents[1] / name) for name in C140_UPSTREAM]
    need(all(r["sha256"] == C140_UPSTREAM[str(Path(r["path"]).relative_to(reader.CODEC.parents[1]))]
             for r in upstream), "RESTORE_ORIGINAL_C140_TRANSITIVE_CODE_SHA")
    measure.pa.set_cpu_count(1)
    measure.pa.set_io_thread_count(1)
    anchor = os.open(JOBS, DIRECTORY)
    try:
        need(os.fstat(anchor).st_dev == want, "RESTORE_WRONG_DEVICE")
        boundary(dest, source, code_roots, {Path(r["path"]) for r in upstream}, measure.ZSTD)
        with archive:
            header, segments = load_bundle(archive, manifest, measure, codecs)
        check = source.stat()
        need((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) ==
             (check.st_dev, check.st_ino, check.st_size, check.st_mtime_ns), "ARCHIVE_IDENTITY_CHANGED_DURING_READ")
        with directory(anchor, dest.name, want, fresh=True) as job:
            bind = {"archive": ref | {"path": str(source)}, "archive_device_inode": [before.st_dev, before.st_ino],
                    "logical_roots": [s["original_root"] for s in manifest["scopes"]], "private_content": str(root),
                    "expected_device": want, "original_reader_sources": original_code + upstream, "seals": approvals}
            put(job, "BINDING.json", [json.dumps(bind, ensure_ascii=False, indent=2).encode()])
            with directory(job, "content", want, fresh=True) as content:
                for name, ref_member in manifest["members"].items():
                    frame_map = header["members"][name][-1]
                    data = b"".join(segments[i] for i in frame_map)
                    need(len(data) == ref_member["bytes"] and digest(data) == ref_member["sha256"], "RESTORE_MEMBER_SHA_MISMATCH")
                    write_member(content, cold.clean_name(name).parts, (data,), want)
            del segments, header
            originals = len(cold.validate_tree(manifest, root, complete=True)[0])
            reading = reader.original_reader(manifest, root)
            need(reading["original_absolute_path_rejection"] == "COMPACT_MEMBER_PATH"
                 and len(reading["in_memory_path_translation_using_original_reader"]) == len(manifest["scopes"]),
                 "RESTORE_STRICT_C140_FULL_LOGICAL_MAPPING")
            tree = cold.validate_tree(manifest, root, complete=True)[0]
            need(len(tree) == originals == len(mapping), "RESTORE_POST_C140_SOURCE_FILE_SHA_DRIFT")
            b = json.dumps({"status": "C140_PRIVATE_RESTORED_FROM_EXPANDED_ARCHIVE", "bundle": args.bundle,
                            "binding": pin(dest / "BINDING.json"), "content_root": str(root),
                            "physical_root_device_inode": [root.stat().st_dev, root.stat().st_ino],
                            "same_device_as_archive": before.st_dev == root.stat().st_dev,
                            "sha_verified_files_before_after_c140": originals,
                            "keys": baseline["keys"], "c140_actual": reading,
                            "elapsed_seconds": time.monotonic() - began,
                            "peak_process_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                            "original_source_writes_or_deletions": 0, "production_lock_opened": False,
                            "deployment_or_cross_device_proven": False}, ensure_ascii=False, indent=2).encode()
            put(job, "COMPLETE.json", [b])
    finally:
        os.close(anchor)
    print(b.decode())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", choices=BUNDLES)
    parser.add_argument("destination")
    parser.add_argument("--expect-sha256", required=True)
    parser.add_argument("--expected-device", type=int)
    parser.add_argument("--intake")
    try:
        os.nice(12)
        resource.setrlimit(resource.RLIMIT_CPU, (190, 200))
        resource.setrlimit(resource.RLIMIT_FSIZE, (24 << 20, 24 << 20))
        restore(parser.parse_args())
    except (ValueError, PermissionError, OSError, struct.error, KeyError) as error:
        print(json.dumps({"status": "RESTORE_REFUSED", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(75)
