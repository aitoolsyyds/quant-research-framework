"""Bounded byte-exact packing of existing TECH265 results."""
from collections import Counter
from contextlib import closing
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import resource
import shutil
import struct
import subprocess
import sys
from tempfile import mkdtemp, TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / "因子研究与量化选股"
STATS = FACTOR / "技术265进度统计"
REPORT = STATS / "技术265存储_2026-12-09_0529实测.json"
REPORT_SHA = "0076177e2615063a2579b0af4c424f87d4e41141c0ef3cb1614b602681bfb0dd"
AXES = (("2010", 122988), ("2011", 123820), ("2024", 641563))
LIMIT = 50 << 20
MAGIC = b"TECH265-PACK-V1\n"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
ORIGINAL = PIPE / "technical_adapter/price265_full_native_adapter_v1"
WIRE = PIPE / "tech265_capacity_checkpoint_wire_v2"
CODEC = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py"
ZSTD_BASE = FACTOR / "Goal接手推进_2026-12-03/technical_zstd_levels_capacity_v1/SUMMARY.json"
VARIANTS = {
    "zstd9": ("zst", ["/opt/homebrew/bin/zstd", "-q", "-T1", "-9"]),
    "zstd19-long25": ("zst", ["/opt/homebrew/bin/zstd", "-q", "-T1", "-19", "--long=25"]),
    "xz6": ("xz", ["/opt/homebrew/bin/xz", "-q", "-T1", "-6", "-c"]),
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def read(path, expected=None):
    require(path.resolve() == path and path.is_file(), "CANONICAL_EXACT_FILE")
    data = path.read_bytes()
    if expected is not None:
        require(len(data) == expected["bytes"] and sha256(data).hexdigest() == expected["sha256"], "SOURCE_PIN_DRIFT")
    return data


def document(path, ref=None):
    return json.loads(read(path, ref))


def ident(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_blocks


def source():
    raw = read(REPORT)
    require(sha256(raw).hexdigest() == REPORT_SHA, "ORIGINAL_STORAGE_OBSERVATION_DRIFT")
    capacity = json.loads(raw)
    progress_path = STATS / "技术265进度_当前.json"
    raw = read(progress_path)
    require(sha256(raw).hexdigest() == capacity["statistics_sha256"], "EXACT_0529_STATISTICS_REQUIRED")
    progress = json.loads(raw)
    index, metadata, scoped = {}, {REPORT, progress_path, ZSTD_BASE}, []
    for year, native in AXES:
        computed, = [r for r in progress["computed_rows"] if (r["year"], r["native"]) == (year, native)]
        accepted, = [r for r in progress["accepted_rows"] if (r["year"], r["native"]) == (year, native)]
        require(computed["keys"] == accepted["keys"] and accepted["samples"] > 0, "ORIGINAL_ACCEPTED_SCOPE_REQUIRED")
        proof = accepted["check_proof"]
        for field in ("exit", "launch", "terminal"):
            if field not in proof:
                continue
            ref = proof[field]
            path = Path(ref["path"])
            verified = document(path, ref)
            metadata.add(path)
            if field == "exit":
                require(type(verified["native_exit"]) is int and verified["native_exit"] == 0 and verified["reason"] is None,
                        "ACCEPTED_NATIVE_ACTUAL_EXIT_REQUIRED")
            if field == "terminal":
                require(verified["status"] == "ANNUAL_NATIVE_CHECK_PASSED" and
                        verified["counts"]["structure"]["checked"] == computed["keys"], "ORIGINAL_NATIVE_TERMINAL_REQUIRED")
        root = Path(computed["output"])
        top, scope = root / "READY.json", root / "SCOPE.json"
        overview, binding = document(top), document(scope)
        child, = overview["natives"]
        nready = Path(child["path"])
        ready = document(nready, child)
        require(overview["binding"] == ready["binding"] == binding and binding["scope"] == [native]
                and overview["keys"] == ready["keys"] == computed["keys"], "ORIGINAL_READY_ROOT_REQUIRED")
        files = {top: None, scope: None, nready: child}
        days = set()
        for cref in ready["blocks"]:
            p = Path(cref["path"])
            commit = document(p, cref)
            require(commit["native"] == native and commit["binding"] == binding and len(commit["tables"]) == 7
                    and not days.intersection(commit["dates"]), "ORIGINAL_UNIQUE_COMMIT_AXIS_REQUIRED")
            days.update(commit["dates"])
            files[p] = cref
            for pin in (*commit["tables"].values(), commit["window"]):
                member = Path(pin["path"])
                require(member.is_relative_to(p.parent) or member == nready.parent / "coordinate_window.parquet",
                        "ORIGINAL_OWNED_RESULT_PATH_REQUIRED")
                require(files.setdefault(member, pin) == pin, "CONFLICTING_COMMIT_MEMBER")
        require(316 * len(days) == computed["keys"], "ORIGINAL_COMPLETE_DATES_REQUIRED")
        label = f"{year}-{native}"
        scoped.append({"year": year, "native": native, "label": label, "keys": computed["keys"], "blocks": len(ready["blocks"]),
                       "independent_accepted_samples": accepted["samples"], "acceptance": proof, "original_root": str(root)})
        for path, pin in files.items():
            st = path.stat()
            require(path.is_relative_to(root) and path.resolve() == path and (pin is None or st.st_size == pin["bytes"]),
                    "ORIGINAL_PAYLOAD_PATH_OR_STAT_DRIFT")
            index[f"{label}/{path.relative_to(root).as_posix()}"] = (path, pin, ident(st))
    require(sum(data[2][2] for data in index.values()) < LIMIT, "50_MIB_SOURCE_LIMIT")
    return capacity, scoped, index, metadata


def restrict(sources):
    allowed = set(sources)
    def gate(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("PRIVATE_PACK_FORBIDS_NETWORK_AND_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if not path.is_relative_to(PROJECT) or path.is_relative_to(HERE):
                return
            if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
                raise PermissionError("PRIVATE_PACK_FORBIDS_ORIGINAL_WRITES")
            if path not in allowed and path.suffix not in {".py", ".pyc"}:
                raise PermissionError("PRIVATE_PACK_FORBIDS_UNBOUND_PROJECT_BODY:" + str(path))
    sys.addaudithook(gate)


def encode(index, scopes, destination):
    objects, members = {}, {}
    inode_alloc = {}
    for target in sorted(index, key=lambda x: (Path(x).name, x)):
        path, ref, old = index[target]
        payload = read(path, ref)
        require(ident(path.stat()) == old, "ORIGINAL_FILE_CHANGED_DURING_PACK")
        digest = sha256(payload).hexdigest()
        objects.setdefault(digest, payload)
        members[target] = {"original": str(path), "sha256": digest, "bytes": len(payload)}
        inode_alloc[old[:2]] = old[-1] * 512
    manifest = {"format": "TECH265-PACK-V1", "scopes": scopes, "members": members,
                "objects": [{"sha256": digest, "bytes": len(data)} for digest, data in objects.items()]}
    manifest_bytes = json.dumps(manifest, ensure_ascii=False, separators=(",", ":")).encode()
    with destination.open("xb") as output:
        output.write(MAGIC + struct.pack(">I", len(manifest_bytes)) + manifest_bytes)
        for data in objects.values():
            output.write(data)
    unique = sum(map(len, objects.values()))
    original = sum(ref["bytes"] for ref in members.values())
    return manifest, {"files": len(members), "source_unique_inodes": len(inode_alloc), "source_logical_bytes": original,
                      "source_attributed_allocated_bytes": sum(inode_alloc.values()), "unique_contents": len(objects),
                      "unique_content_bytes": unique, "duplicate_content_bytes": original - unique,
                      "manifest_plain_bytes": len(manifest_bytes), "uncompressed_container_bytes": destination.stat().st_size}


def restore(stream, target):
    require(stream.read(len(MAGIC)) == MAGIC, "PACK_FORMAT")
    size, = struct.unpack(">I", stream.read(4))
    require(0 < size <= 4 << 20, "PACK_INDEX_CAP")
    index = json.loads(stream.read(size))
    values = {}
    require(sum(row["bytes"] for row in index["objects"]) < LIMIT, "PACK_DECODE_CONTENT_CAP")
    for row in index["objects"]:
        digest, count = row["sha256"], row["bytes"]
        data = stream.read(count)
        require(len(data) == count and sha256(data).hexdigest() == digest and digest not in values, "PACK_OBJECT_SHA")
        values[digest] = data
    require(stream.read(1) == b"", "PACK_TRAILING_CONTENT")
    target.mkdir()
    for name, entry in index["members"].items():
        path = target / name
        require(path.resolve() == path and path.is_relative_to(target) and path != target, "PACK_MEMBER_PATH")
        data = values[entry["sha256"]]
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as file:
            file.write(data)
        read(path, entry)
    return index


def decompress(archive, target):
    codec = "/opt/homebrew/bin/zstd" if archive.suffix == ".zst" else "/opt/homebrew/bin/xz"
    require(archive.suffix in {".zst", ".xz"}, "PACK_CODEC_REQUIRED")
    with subprocess.Popen([codec, "-dc", str(archive)], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        with closing(proc.stdout) as stream:
            manifest = restore(stream, target)
        error = proc.stderr.read().decode()
        require(proc.wait(timeout=20) == 0, "DECOMPRESSOR_EXIT:" + error)
    return manifest


def original_reader(manifest, restored):
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    sys.path[:0] = [str(ORIGINAL), str(WIRE)]
    import compact
    from wire_book import WireBook
    spec = importlib.util.spec_from_file_location("_tech265_pack_c140_exact", CODEC)
    codec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(codec)
    paths = {row["original"]: restored / name for name, row in manifest["members"].items()}
    results, mismatch = [], None
    for scope in manifest["scopes"]:
        root = restored / scope["label"]
        ready = document(root / "READY.json")
        child, = ready["natives"]
        native_ready = document(paths[child["path"]], child)
        book = WireBook(codec)
        seen, states = set(), Counter()
        for ref in native_ready["blocks"]:
            cm_path = paths[ref["path"]]
            block = document(cm_path, ref)
            w = block["window"]
            if not seen:
                wref = w | {"path": str(paths[w["path"]])}
                window = codec.Window(codec.table_from_pin(wref, "window", 16 << 20))
            if mismatch is None:
                try:
                    compact.read_committed(codec, block, cm_path.parent, book, window, absorb=True)
                except ValueError as error:
                    require(str(error) == "COMPACT_MEMBER_PATH", str(error))
                    mismatch = str(error)
                require(mismatch is not None, "ORIGINAL_READER_UNEXPECTEDLY_ACCEPTED_RELOCATED_PATHS")
            refs = {key: value | {"path": str(paths[value["path"]])} for key, value in block["tables"].items()}
            keys, counts = compact.read_committed(codec, block | {"tables": refs}, cm_path.parent, book, window, absorb=True)
            require(not seen.intersection(keys), "RESTORED_CROSS_BLOCK_DUPLICATE")
            seen.update(keys)
            states.update(counts)
        require(len(seen) == scope["keys"] and dict(states) == ready["states"], "RESTORED_ORIGINAL_SCOPE_DRIFT")
        results.append({"year": scope["year"], "native": scope["native"], "keys": len(seen), "states": dict(states),
                        "canonical_per_block_checks": scope["blocks"]})
    return {"immutable_disk_manifests": True, "original_absolute_path_rejection": mismatch,
            "in_memory_path_translation_using_original_reader": results, "production_adapter_or_replacement": False}


def main():
    capacity, scopes, index, metadata = source()
    restrict([item[0] for item in index.values()] + list(metadata))
    run = Path(mkdtemp(prefix="pack-", dir=HERE)).resolve()
    keys = sum(scope["keys"] for scope in scopes)
    measured = {}
    with TemporaryDirectory(prefix="work-", dir=run) as temp:
        temp = Path(temp)
        blob = temp / "pack.bin"
        manifest, original = encode(index, scopes, blob)
        for variant, (ext, argv) in VARIANTS.items():
            archive = run / f"{variant}.{ext}"
            pack_start = time.monotonic()
            with archive.open("xb") as output:
                execution = subprocess.run([*argv, "-c" , str(blob)] if "-c" not in argv else [*argv, str(blob)],
                                           stdout=output, stderr=subprocess.PIPE, check=False, timeout=150)
            require(execution.returncode == 0, execution.stderr.decode())
            packed = time.monotonic() - pack_start
            start = time.monotonic()
            restored = temp / variant
            require(decompress(archive, restored) == manifest, "RESTORED_ORIGINAL_INDEX_DRIFT")
            elapsed = time.monotonic() - start
            encoded, alloc = archive.stat().st_size, archive.stat().st_blocks * 512
            measured[variant] = {"logical_bytes": encoded, "attributed_allocated_bytes": alloc,
                                 "allocated_bytes_per_key": alloc / keys, "all_file_sha256_passed": len(index),
                                 "compress_seconds_one_run": packed, "unpack_and_verify_seconds_one_run": elapsed}
        choice = min(measured, key=lambda mode: measured[mode]["logical_bytes"])
        checked = original_reader(manifest, temp / choice)
        require(all(ident(path.stat()) == stamp for path, _, stamp in index.values()), "ORIGINAL_FILES_CHANGED")
    report = {"status": "PRIVATE_BYTE_EXACT_TECH265_ARCHIVE_AND_ORIGINAL_READER_CHECKED", "source_report_sha256": REPORT_SHA,
              "source_report_floor_bytes_per_remaining_key": capacity["available_bytes_per_remaining_key_at_execution_floor"],
              "source_report_attributed_bytes_per_key": capacity["attributed_allocated_bytes_per_measured_key"],
              "scopes": scopes, "keys": keys, "source": original | {"allocated_bytes_per_key":
              original["source_attributed_allocated_bytes"] / keys}, "archives": measured, "smallest": choice,
              "original_reader": checked, "old_zstd_benchmark_summary": ZSTD_BASE.as_posix(),
              "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
              "new_factor_calls": 0, "raw_market_body_reads": 0, "old_files_written": 0, "old_files_deleted": 0,
              "whole_history_fit_proven": False, "production_lock_opened": False}
    (run / "RESULT.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(run / "RESULT.json")


if __name__ == "__main__":
    if sys.argv[1:] == []:
        main()
    elif len(sys.argv) == 3 and sys.argv[1] == "unpack":
        archive = Path(sys.argv[2]).resolve(strict=True)
        require(archive.is_relative_to(HERE) and archive.is_file(), "PRIVATE_ARCHIVE_REQUIRED")
        restrict(())
        dest = Path(mkdtemp(prefix="restore-", dir=HERE)).resolve() / "content"
        bundle = decompress(archive, dest)
        print(json.dumps({"output": str(dest), "verified_member_sha256": len(bundle["members"])}, ensure_ascii=False))
    else:
        raise SystemExit("Use probe.py [unpack OWNED_ARCHIVE]")
