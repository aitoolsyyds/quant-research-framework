"""Test lossless grouping of already encoded Parquet byte spans, without table writes."""
from collections import defaultdict
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
from tempfile import mkdtemp, TemporaryDirectory
import time

import pyarrow as pa
import pyarrow.parquet as pq
from probe import HERE, LIMIT, decompress, read, require, restrict

MAGIC = b"TECH265-PARQUET-SPAN-PACK-V1\n"
ZSTD = "/opt/homebrew/bin/zstd"


def file_parts(name, data):
    kind = Path(name).name
    if not name.endswith(".parquet"):
        return [((kind, "whole"), data)]
    require(data[:4] == data[-4:] == b"PAR1", "PARQUET_BYTE_BOUNDARIES")
    footer = len(data) - 8 - struct.unpack("<I", data[-8:-4])[0]
    cuts = []
    parquet = pq.ParquetFile(pa.BufferReader(data), pre_buffer=False)
    for i in range(parquet.metadata.num_row_groups):
        group = parquet.metadata.row_group(i)
        for j in range(group.num_columns):
            column = group.column(j)
            start = min(x for x in (column.dictionary_page_offset, column.data_page_offset) if x is not None and x >= 4)
            end = start + column.total_compressed_size
            cuts.append((start, end, column.path_in_schema))
    parquet.close()
    output, offset = [], 0
    for a, b, label in sorted(cuts):
        require(offset <= a < b <= footer, "PARQUET_NONOVERLAPPING_COMPRESSED_SPANS")
        if offset < a:
            output.append(((kind, "framing"), data[offset:a]))
        output.append(((kind, "column", label), data[a:b]))
        offset = b
    output.append(((kind, "footer"), data[offset:]))
    return output


def pack(manifest, root, output):
    keyed, groups, counters = {}, defaultdict(list), defaultdict(int)
    entries, order = {}, []
    for name, entry in sorted(manifest["members"].items()):
        path = root / name
        original = read(path, entry)
        fragments = []
        for key, data in file_parts(name, original):
            if not data:
                continue
            digest = sha256(data).hexdigest()
            if digest not in keyed:
                keyed[digest] = data
                groups[key].append(digest)
                counters[key[1]] += len(data)
            fragments.append(digest)
        require(b"".join(keyed[x] for x in fragments) == original, "EXACT_FILE_SPAN_UNION")
        entries[name] = {"sha256": entry["sha256"], "bytes": entry["bytes"], "spans": fragments}
    for group in sorted(groups):
        order.extend(groups[group])
    positions = {digest: i for i, digest in enumerate(order)}
    for value in entries.values():
        value["spans"] = [positions[digest] for digest in value["spans"]]
    index = {"entries": entries, "span_sizes": [len(keyed[digest]) for digest in order]}
    meta = json.dumps(index, ensure_ascii=False, separators=(",", ":")).encode()
    with output.open("xb") as stream:
        stream.write(MAGIC + struct.pack(">I", len(meta)) + meta)
        for digest in order:
            stream.write(keyed[digest])
    return dict(original_files=len(entries), unique_exact_spans=len(order),
                all_unique_span_bytes=sum(map(len, keyed.values())), index_bytes=len(meta),
                attributed_unique_span_bytes_by_segment_kind=dict(counters))


def verify(archive, manifest):
    with subprocess.Popen([ZSTD, "-dc", str(archive)], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        stream = proc.stdout
        require(stream.read(len(MAGIC)) == MAGIC, "SPAN_PACK_FORMAT")
        size, = struct.unpack(">I", stream.read(4))
        require(0 < size <= 4 << 20, "SPAN_PACK_INDEX_CAP")
        index = json.loads(stream.read(size))
        require(sum(index["span_sizes"]) < LIMIT, "SPAN_PACK_PAYLOAD_CAP")
        fragments = [stream.read(n) for n in index["span_sizes"]]
        require(all(len(part) == n for part, n in zip(fragments, index["span_sizes"], strict=True))
                and stream.read(1) == b"" and proc.wait(timeout=20) == 0, "SPAN_PACK_DECODE_COMPLETE")
    require(index["entries"].keys() == manifest["members"].keys(), "SPAN_PACK_MEMBERS_DRIFT")
    for name, ref in index["entries"].items():
        orig = manifest["members"][name]
        raw = b"".join(fragments[i] for i in ref["spans"])
        require(len(raw) == ref["bytes"] == orig["bytes"]
                and sha256(raw).hexdigest() == ref["sha256"] == orig["sha256"], "SPAN_PACK_WHOLE_FILE_SHA_DRIFT:" + name)
    return len(index["entries"])


def main():
    os.nice(5)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    source = Path(sys.argv[1]).resolve(strict=True)
    require(source.is_relative_to(HERE) and source.suffix == ".zst", "EXACT_PRIVATE_ARCHIVE_REQUIRED")
    restrict(())
    run = Path(mkdtemp(prefix="spans-", dir=HERE)).resolve()
    with TemporaryDirectory(dir=run) as temp:
        temp = Path(temp)
        restored = temp / "restored"
        manifest = decompress(source, restored)
        payload = temp / "span-pack.bin"
        start = time.monotonic()
        details = pack(manifest, restored, payload)
        split_seconds = time.monotonic() - start
        destination = run / "parquet-byte-spans.zst"
        start = time.monotonic()
        with destination.open("xb") as out:
            subprocess.run([ZSTD, "-q", "-T1", "-19", "--long=25", "-c", str(payload)],
                           stdout=out, check=True, timeout=150)
        write_seconds = time.monotonic() - start
        files = verify(destination, manifest)
    count = sum(scope["keys"] for scope in manifest["scopes"])
    before, result = source.stat(), destination.stat()
    final = {"status": "PRIVATE_EXACT_PARQUET_COMPRESSED_BYTE_SPANS_PRESERVED", "keys": count,
             "original_archive": str(source), "comparable_original_whole_file_archive_bytes": before.st_size,
             "whole_file_archive_allocated_bytes": before.st_blocks * 512,
             "span_archive": str(destination), "span_archive_bytes": result.st_size,
             "span_archive_allocated_bytes": result.st_blocks * 512,
             "span_archive_allocated_bytes_per_key": result.st_blocks * 512 / count,
             "restored_original_file_sha256_verified": files, "span_split_seconds_one_run": split_seconds,
             "compress_seconds_one_run": write_seconds, "parquet_table_files_reencoded": 0, "raw_market_bodies_read": 0,
             "output_pack_details": details}
    (run / "RESULT.json").write_text(json.dumps(final, indent=2) + "\n", encoding="utf-8")
    print(run / "RESULT.json")


if __name__ == "__main__":
    main()
