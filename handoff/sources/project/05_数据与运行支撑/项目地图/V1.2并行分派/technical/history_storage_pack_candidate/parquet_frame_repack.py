"""Measure a reversible repack of the existing sealed three-security-year sample."""

import argparse
from collections import defaultdict
import ctypes
from hashlib import sha256
import json
import os
from pathlib import Path
import struct
import subprocess
from tempfile import TemporaryDirectory, mkdtemp
import time

import pyarrow as pa

from parquet_spans import ZSTD
from probe import HERE, LIMIT, REPORT, REPORT_SHA, decompress, read, require, restrict


SOURCE = HERE / "pack-buhwsv7i/zstd19-long25.zst"
SOURCE_SHA = "ea0a015f16558fd2457099490ba80e8b68211261c1a6dc3fc7ff8d215a23f7bc"
CAP = 150 << 20
MAGIC = b"TECH265-FRAME-REPACK-V2\n"
FRAME_MAGIC = bytes.fromhex("28b52ffd")
CODECS = {level: pa.Codec("zstd", compression_level=level) for level in (1, 6)}
MODES = (("frame.zst", [ZSTD, "-q", "-T1", "-19", "--long=25", "-c"], [ZSTD, "-dc"]),
         ("frame.xz", ["/opt/homebrew/bin/xz", "-q", "-T1", "-6e", "-c"], ["/opt/homebrew/bin/xz", "-dc"]))
LIBZSTD = ctypes.CDLL("/opt/homebrew/lib/libzstd.1.dylib")
LIBZSTD.ZSTD_findFrameCompressedSize.argtypes = (ctypes.c_char_p, ctypes.c_size_t)
LIBZSTD.ZSTD_findFrameCompressedSize.restype = ctypes.c_size_t
LIBZSTD.ZSTD_isError.argtypes = (ctypes.c_size_t,)
LIBZSTD.ZSTD_isError.restype = ctypes.c_uint
LIBZSTD.ZSTD_getFrameContentSize.argtypes = (ctypes.c_char_p, ctypes.c_size_t)
LIBZSTD.ZSTD_getFrameContentSize.restype = ctypes.c_ulonglong


def parts(data):
    cursor = scanned = 0
    while (start := data.find(FRAME_MAGIC, scanned)) >= 0:
        rest = data[start:]
        compressed_bytes = LIBZSTD.ZSTD_findFrameCompressedSize(rest, len(rest))
        scanned = start + 1
        if LIBZSTD.ZSTD_isError(compressed_bytes) or compressed_bytes > len(rest):
            continue
        frame = rest[:compressed_bytes]
        plain_bytes = LIBZSTD.ZSTD_getFrameContentSize(frame, compressed_bytes)
        if not 0 < plain_bytes <= 1 << 20:
            continue
        try:
            plain = CODECS[1].decompress(frame, plain_bytes).to_pybytes()
        except (OSError, ValueError):
            continue
        for level, codec in CODECS.items():
            if codec.compress(plain).to_pybytes() == frame:
                if cursor < start:
                    yield 0, data[cursor:start]
                yield level, plain
                cursor = start + compressed_bytes
                break
        scanned = start + compressed_bytes
    if cursor < len(data):
        yield 0, data[cursor:]


def write_sample(manifest, source, destination):
    grouped = defaultdict(list)
    files, seen = {}, set()
    for name, pin in sorted(manifest["members"].items()):
        payload = read(source / name, pin)
        fragments = list(parts(payload)) if name.endswith(".parquet") else [(0, payload)]
        files[name] = fragments
        for fragment in fragments:
            if fragment not in seen:
                grouped[(Path(name).name, fragment[0])].append(fragment)
                seen.add(fragment)
    ordered = [fragment for key in sorted(grouped) for fragment in grouped[key]]
    offsets = {fragment: i for i, fragment in enumerate(ordered)}
    index = json.dumps({"codec_pyarrow": pa.__version__,
                        "segments": [[level, len(data)] for level, data in ordered],
                        "members": {name: {"bytes": manifest["members"][name]["bytes"],
                                           "sha256": manifest["members"][name]["sha256"],
                                           "segments": [offsets[f] for f in fragments]}
                                    for name, fragments in files.items()}},
                       separators=(",", ":"), ensure_ascii=False).encode()
    require(sum(len(data) for _, data in ordered) < CAP and len(index) < 4 << 20, "FRAME_PACK_SAMPLE_CAP")
    with destination.open("xb") as output:
        output.write(MAGIC + struct.pack(">I", len(index)) + index)
        for _, data in ordered:
            output.write(data)
    return sum(level != 0 for level, _ in ordered)


def restore_sample(archive, unpack, target, manifest=None):
    with subprocess.Popen([*unpack, str(archive)], stdout=subprocess.PIPE) as proc:
        stream = proc.stdout
        require(stream.read(len(MAGIC)) == MAGIC, "FRAME_PACK_MAGIC")
        length, = struct.unpack(">I", stream.read(4))
        require(0 < length < 4 << 20, "FRAME_PACK_INDEX_CAP")
        index = json.loads(stream.read(length))
        require(index["codec_pyarrow"] == pa.__version__ and sum(n for _, n in index["segments"]) < CAP
                and all(level in (0, 1, 6) and 0 <= n < CAP for level, n in index["segments"]),
                "FRAME_PACK_RESTORE_SCOPE")
        restored = []
        for level, n in index["segments"]:
            data = stream.read(n)
            require(len(data) == n and n >= 0, "FRAME_PACK_SHORT_SEGMENT")
            restored.append(CODECS[level].compress(data).to_pybytes() if level else data)
        require(stream.read(1) == b"" and proc.wait(timeout=30) == 0, "FRAME_PACK_DECODE_COMPLETE")
    members = index["members"]
    require(sum(pin["bytes"] for pin in members.values()) < LIMIT
            and all(0 <= pin["bytes"] < LIMIT for pin in members.values()), "FRAME_PACK_RESTORE_FILE_CAP")
    if manifest is not None:
        require(members.keys() == manifest["members"].keys(), "FRAME_PACK_MEMBER_SET_CHANGED")
    target.mkdir()
    for name, pin in members.items():
        if manifest is not None:
            source = manifest["members"][name]
            require(source["sha256"] == pin["sha256"] and source["bytes"] == pin["bytes"], "FRAME_PACK_SOURCE_SHA:" + name)
        require(all(0 <= i < len(restored) for i in pin["segments"])
                and sum(len(restored[i]) for i in pin["segments"]) == pin["bytes"], "FRAME_PACK_SEGMENT_INDEX:" + name)
        raw = b"".join(restored[i] for i in pin["segments"])
        require(len(raw) == pin["bytes"] and sha256(raw).hexdigest() == pin["sha256"], "FRAME_PACK_MEMBER_SHA:" + name)
        path = target / name
        require(path.resolve() == path and path.is_relative_to(target) and path != target, "FRAME_PACK_MEMBER_PATH")
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as output:
            output.write(raw)
        read(path, pin)
    return len(members)


def restore_from_receipt(archive, receipt):
    require(archive.is_relative_to(HERE) and receipt.parent == archive.parent, "FRAME_PACK_LOCAL_ARCHIVE_REQUIRED")
    result = json.loads(read(receipt))
    require(result["format"] == "TECH265-FRAME-REPACK-V2", "FRAME_PACK_RECEIPT_FORMAT")
    pin = result["results"][archive.name]
    digest = sha256(read(archive, {"bytes": pin["archive_bytes"], "sha256": pin["archive_sha256"]})).hexdigest()
    unpack, = [unpack for name, _, unpack in MODES if name == archive.name]
    target = Path(mkdtemp(prefix="frame-restore-", dir=HERE)).resolve() / "files"
    files = restore_sample(archive, unpack, target)
    require(files == pin["source_files_restored_to_sha256"], "FRAME_PACK_RESTORE_FILE_COUNT")
    proof = {"status": "STANDALONE_PRIVATE_FRAME_RESTORE_VERIFIED", "archive_sha256": digest,
             "restored_files": files, "source_archive_needed": False, "destination": str(target)}
    output = target.parent / "RESULT.json"
    output.write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")
    print(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--restore", type=Path)
    parser.add_argument("--receipt", type=Path)
    args = parser.parse_args()
    if (args.restore is None) != (args.receipt is None):
        parser.error("--restore and --receipt must be provided together")
    os.nice(10)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    if args.restore is not None:
        restrict(())
        restore_from_receipt(args.restore.resolve(strict=True), args.receipt.resolve(strict=True))
        return
    read(REPORT, {"bytes": REPORT.stat().st_size, "sha256": REPORT_SHA})
    read(SOURCE, {"bytes": SOURCE.stat().st_size, "sha256": SOURCE_SHA})
    restrict(())
    run = Path(mkdtemp(prefix="frame-repack-", dir=HERE)).resolve()
    with TemporaryDirectory(dir=run) as scratch:
        restored = Path(scratch) / "restored"
        manifest = decompress(SOURCE, restored)
        count = sum(scope["keys"] for scope in manifest["scopes"])
        require(count == 210456 and len(manifest["members"]) == 1348, "SEALED_FRAME_TEST_SAMPLE")
        payload = Path(scratch) / "prepared"
        unique_frames = write_sample(manifest, restored, payload)
        results = {}
        for name, pack, unpack in MODES:
            output = run / name
            started = time.monotonic()
            with output.open("xb") as stream:
                subprocess.run([*pack, str(payload)], stdout=stream, timeout=180, check=True)
            pack_seconds = time.monotonic() - started
            files = restore_sample(output, unpack, Path(scratch) / f"restored-{name}", manifest)
            st = output.stat()
            results[name] = {"archive_bytes": st.st_size, "archive_sha256": sha256(read(output)).hexdigest(),
                             "allocated_bytes": st.st_blocks * 512,
                             "allocated_bytes_per_key": st.st_blocks * 512 / count, "pack_seconds": pack_seconds,
                             "source_files_restored_to_sha256": files}
    receipt = {"status": "PRIVATE_REVERSIBLE_ZSTD_FRAME_SAMPLE_VERIFIED", "format": "TECH265-FRAME-REPACK-V2", "keys": count,
               "source_archive_sha256": SOURCE_SHA, "unique_exact_zstd_frames": unique_frames,
               "pyarrow_version": pa.__version__, "previous_source_archive_allocated_bytes": SOURCE.stat().st_blocks * 512,
               "capacity_baseline_sha256": REPORT_SHA, "results": results, "production_applied": False}
    (run / "RESULT.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    print(run / "RESULT.json")


if __name__ == "__main__":
    main()
