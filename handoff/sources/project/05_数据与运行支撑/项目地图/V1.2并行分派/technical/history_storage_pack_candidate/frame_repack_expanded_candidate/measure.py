"""One low-priority, one-thread, private candidate archive measurement."""
import argparse
import ast
from collections import defaultdict
from contextlib import contextmanager
import ctypes
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import struct
import subprocess
import sys
from tempfile import mkdtemp
import time

import pyarrow as pa

from freeze import BOUNDED_BUNDLES, HERE, INITIAL, INITIAL_SHA, PROJECT, need, pin, sha, stamp

SELECTION = HERE / "SELECTION.json"
SELECTION_SHA = "467c1b44489ca55a327dc9b3eaf7915f5179d6589ce39065d0d4dfeec0769e06"
ZSTD = "/opt/homebrew/bin/zstd"
PACK = (ZSTD, "-q", "-T1", "-19", "--long=25", "--no-progress", "-c")
UNPACK = (ZSTD, "-q", "-dc")
CAP = 150 << 20
INDEX_LIMIT = 4 << 20
MAGIC = b"TECH265-EXPANDED-FRAME-BENCH-PACK-V1\n"


def original_frame_scan(raw):
    tree = ast.parse(raw)
    nodes = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "parts":
            nodes.append(node)
        elif isinstance(node, ast.Assign):
            key = ast.unparse(node.targets[0])
            if key in ("FRAME_MAGIC", "CODECS", "ZLIB") or key.startswith("ZLIB.ZSTD_"):
                nodes.append(node)
    need(len(nodes) == 10, "ORIGINAL_ZSTD_FRAME_FUNCTION_AND_CODEC_CONFIGURATION")
    namespace = {"pa": pa, "ctypes": ctypes}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(INITIAL), "exec"), namespace)
    return namespace["parts"], namespace["CODECS"]


def restrict(run, permitted):
    def audit(event, args):
        if event.startswith("socket.") or event in ("fcntl.flock", "fcntl.lockf"):
            raise PermissionError("PRIVATE_BENCHMARK_FORBIDS_LEASE_OR_NETWORK")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            flags = args[2]
            writing = flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND)
            need(not writing or path.is_relative_to(run), "PRIVATE_ONLY_FILE_WRITE:" + str(path))
            if path.is_relative_to(PROJECT):
                need(path.is_relative_to(run) or path in permitted, "EXACT_BENCHMARK_BODY_WHITELIST:" + str(path))
        if event in ("os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.symlink", "os.link"):
            for value in args[:2] if event in ("os.rename", "os.symlink", "os.link") else args[:1]:
                path = Path(os.fsdecode(value))
                need(path.is_absolute() and path.resolve().is_relative_to(run), "PRIVATE_ONLY_MUTATION:" + str(path))
        if event == "subprocess.Popen":
            exe, argv, *_ = args
            need(exe == ZSTD and isinstance(argv, list) and
                 any(tuple(argv[:-1]) == command for command in (PACK, UNPACK))
                 and Path(argv[-1]).resolve().is_relative_to(run), "ONLY_BOUND_PRIVATE_ZSTD_CHILD")
    sys.addaudithook(audit)


def geometry(path):
    s = path.stat()
    return {"logical_bytes": s.st_size, "allocated_bytes": s.st_blocks * 512, "stat_blocks": s.st_blocks,
            "device": s.st_dev, "inode": s.st_ino}


@contextmanager
def private_scratch(run):
    scratch = Path(mkdtemp(prefix="scratch-", dir=run))
    try:
        yield scratch
    finally:
        for item in sorted(scratch.rglob("*"), key=lambda path: len(path.parts), reverse=True):
            need(item.resolve().is_relative_to(scratch) and not item.is_symlink(), "PRIVATE_CLEANUP_PATH")
            if item.is_dir():
                item.rmdir()
            else:
                item.unlink()
        scratch.rmdir()


def setup(sources, parts, prepared, mode):
    grouped = defaultdict(list)
    seen, pointers, records = set(), {}, {}
    for member, ref in sorted(sources.items()):
        path = Path(ref["path"])
        raw = path.read_bytes()
        need(len(raw) == ref["bytes"] and sha(raw) == ref["sha256"] and stamp(path) == ref["stamp"],
             "ORIGINAL_OWNED_SOURCE_SHA_OR_INODE_DRIFT:" + str(path))
        fragments = list(parts(raw)) if mode == "frame" and member.endswith(".parquet") else [(0, raw)]
        pointers[member] = fragments
        records[member] = [ref["bytes"], ref["sha256"], ref["path"]]
        for fragment in fragments:
            if fragment not in seen:
                grouped[(Path(member).name, fragment[0])].append(fragment)
                seen.add(fragment)
    ordered = [fragment for key in sorted(grouped) for fragment in grouped[key]]
    offsets = {fragment: i for i, fragment in enumerate(ordered)}
    header = {
        "mode": mode, "pyarrow": pa.__version__, "selection_sha256": SELECTION_SHA,
        "segments": [[level, len(data)] for level, data in ordered],
        "members": {member: [*records[member], [offsets[f] for f in fragments]]
                    for member, fragments in pointers.items()},
    }
    wire = json.dumps(header, ensure_ascii=False, separators=(",", ":")).encode()
    need(sum(len(data) for _, data in ordered) <= CAP and len(wire) < INDEX_LIMIT, "CONTAINER_BYTE_BUDGET")
    with prepared.open("xb") as out:
        out.write(MAGIC + struct.pack(">I", len(wire)) + wire)
        for _, data in ordered:
            out.write(data)
    return {"unique_segments": len(ordered), "unique_reconstructed_frames": sum(level != 0 for level, _ in ordered),
            "index_logical_bytes": len(wire), "prepared_logical_bytes": prepared.stat().st_size}


def restore(archive, output, sources, codecs, mode):
    with subprocess.Popen([*UNPACK, str(archive)], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        stream = child.stdout
        need(stream.read(len(MAGIC)) == MAGIC, "ORIGINAL_ARCHIVE_MAGIC")
        length, = struct.unpack(">I", stream.read(4))
        need(0 < length < INDEX_LIMIT, "DECOMPRESSION_INDEX_BUDGET")
        data = json.loads(stream.read(length))
        need(data["pyarrow"] == pa.__version__ and data["mode"] == mode
             and data["selection_sha256"] == SELECTION_SHA and data["members"].keys() == sources.keys()
             and sum(n for _, n in data["segments"]) <= CAP, "ARCHIVE_INDEX_CUSTODY_OR_BUDGET")
        restored = []
        for level, n in data["segments"]:
            raw = stream.read(n)
            need(level in (0, 1, 6) and len(raw) == n, "ARCHIVE_SEGMENT_LENGTH_OR_LEVEL")
            restored.append(codecs[level].compress(raw).to_pybytes() if level else raw)
        need(stream.read(1) == b"" and child.wait(timeout=30) == 0 and not child.stderr.read(), "DECODE_COMPLETE")
    checked = {}
    for member, ref in sources.items():
        size, digest, logical_owner, groups = data["members"][member]
        need([size, digest, logical_owner] == [ref["bytes"], ref["sha256"], ref["path"]], "EMBEDDED_MEMBER_CUSTODY")
        destination = output / member
        need(destination.resolve() == destination and destination.is_relative_to(output), "EXACT_PRIVATE_RESTORE_ROOT")
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("xb") as target:
            for index in groups:
                need(type(index) is int and 0 <= index < len(restored), "SEGMENT_INDEX_BOUNDS")
                target.write(restored[index])
        reread = pin(destination)
        need(reread["bytes"] == size and reread["sha256"] == digest, "ORIGINAL_FILE_SHA_AFTER_DISK_RESTORE:" + member)
        checked[member] = digest
    need(len(checked) == len(sources), "WHOLE_PACK_ACTUAL_DISK_SHA_REQUIRED")
    return {"files": len(checked), "members_sha256_tree": sha(json.dumps(checked, sort_keys=True).encode())}


def experiment(run, label):
    os.nice(12)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    resource.setrlimit(resource.RLIMIT_CPU, (140, 150))
    resource.setrlimit(resource.RLIMIT_FSIZE, (160 << 20, 160 << 20))
    need(shutil.disk_usage(run).free > 9 << 30, "DISK_RESERVE_FOR_PRIVATE_ARCHIVES")
    raw = SELECTION.read_bytes()
    frozen = json.loads(raw)
    initial = INITIAL.read_bytes()
    need(sha(raw) == SELECTION_SHA and sha(initial) == INITIAL_SHA, "FROZEN_SELECTION_OR_FRAME_SCAN_CHANGED")
    parts, codecs = original_frame_scan(initial)
    scopes = [s for s in frozen["scopes"] if label == "joined" or s["label"] in BOUNDED_BUNDLES.get(label, (label,))]
    need(bool(scopes), "UNKNOWN_ARCHIVE_SCOPE")
    keys = sum(s["keys"] for s in scopes)
    sources = {name: ref for scope in scopes for name, ref in scope["members"].items()}
    restrict(run, {Path(ref["path"]) for ref in sources.values()})
    source_alloc = {tuple(ref["stamp"][:2]): ref["stamp"][-1] * 512 for ref in sources.values()}
    results = {}
    with private_scratch(run) as temp:
        for mode in ("whole_file", "frame"):
            prepared = Path(temp) / f"{mode}.bin"
            archive = run / f"{mode}.zst"
            phase_start = time.monotonic()
            container = setup(sources, parts, prepared, mode)
            prep_seconds = time.monotonic() - phase_start
            started = time.monotonic()
            with archive.open("xb") as out:
                job = subprocess.run([*PACK, str(prepared)], check=True, stdout=out, stderr=subprocess.PIPE, timeout=150)
                need(not job.stderr, "COMPRESSOR_DIAGNOSTIC")
                out.flush()
                os.fsync(out.fileno())
            elapsed = time.monotonic() - started
            began = time.monotonic()
            restored = restore(archive, Path(temp) / f"restored-{mode}", sources, codecs, mode)
            closed = geometry(archive)
            results[mode] = {
                "archive": pin(archive), **closed, "allocated_bytes_per_key": closed["allocated_bytes"] / keys,
                "pack_elapsed_observed_seconds": elapsed, "prepare_elapsed_observed_seconds": prep_seconds,
                "restore_elapsed_observed_seconds": time.monotonic() - began, "restored": restored, **container,
            }
            prepared.unlink()
    need(all(stamp(Path(ref["path"])) == ref["stamp"] for ref in sources.values()), "ORIGINAL_SOURCE_CHANGED")
    need(results["frame"]["restored"] == results["whole_file"]["restored"], "SOURCE_TREE_CUSTODY_MISMATCH")
    print(json.dumps({
        "status": "PASS_ALL_MEMBERS_RESTORED_AND_SHA_VERIFIED_FROM_DISK", "scope": label,
        "scopes": [scope["label"] for scope in scopes], "keys": keys, "source_members": len(sources),
        "source_attributed_allocated_bytes": sum(source_alloc.values()),
        "source_logical_bytes": sum(ref["bytes"] for ref in sources.values()), "results": results,
        "selection_sha256": SELECTION_SHA, "pyarrow": pa.__version__, "pack_argv": list(PACK),
        "process_nice": os.nice(0), "rss_self_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "rss_children_bytes": resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
        "original_bodies_written_or_deleted": 0, "raw_or_prepared_market_reads": 0,
        "production_lock_opened": False, "production_applied": False,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=Path)
    parser.add_argument("label")
    args = parser.parse_args()
    need(args.run == args.run.resolve() and args.run.is_relative_to(HERE) and args.run.is_dir()
         and args.run != HERE, "EXACT_PRIVATE_RUN_DIR")
    experiment(args.run, args.label)
