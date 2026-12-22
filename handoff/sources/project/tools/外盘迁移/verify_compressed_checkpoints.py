"""Verify archived gzip inputs, financial buffers, and Beta Parquet footers."""

import argparse
import gzip
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import zlib

from verify_delivery_files import verify


def gzip_fingerprint(path):
    digest = sha256()
    size = 0
    with gzip.open(path, "rb") as stream:
        while chunk := stream.read(256 * 1024):
            digest.update(chunk)
            size += len(chunk)
    return size, digest.hexdigest()


def verify_footers(source):
    from pyarrow.parquet import read_metadata

    pins = json.loads((source.parent / "footer_checkpoint_pins.json").read_bytes())
    expected = {source / f"footer_{pin['file_id']:03d}.zlib": pin for pin in pins}
    if len(expected) != len(pins) or expected.keys() != set(source.iterdir()):
        raise ValueError("Footer pins do not exactly match the archived files")
    for path, pin in expected.items():
        compressed = path.read_bytes()
        decompressor = zlib.decompressobj()
        footer = decompressor.decompress(compressed, max_length=pin["mini_bytes"] + 1)
        if (not decompressor.eof or decompressor.unused_data or len(footer) != pin["mini_bytes"]
                or sha256(footer).hexdigest() != pin["mini_sha256"]
                or len(compressed) != pin["compressed_bytes"]
                or sha256(compressed).hexdigest() != pin["compressed_sha256"]):
            raise ValueError(f"Stored footer does not match its original pin: {path}")
        read_metadata(BytesIO(footer))


def verify_buffers(source):
    ledger = json.loads((source.parent / "read_ledger.json").read_bytes())
    rows = [(index, row) for index, row in enumerate(ledger["reads"], 1) if not row.get("checkpoint_reuse")]
    expected = {
        source.parent / row.get("checkpoint", f"verified_buffers/{index:04}.gz"): row
        for index, row in rows
    }
    if len(expected) != len(rows) or expected.keys() != set(source.iterdir()):
        raise ValueError("Buffer ledger does not exactly match the archived files")
    for path, record in expected.items():
        if gzip_fingerprint(path) != (record["bytes"], record["sha256"]):
            raise ValueError(f"Decompressed buffer differs from the original receipt: {path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    verify(args.source, args.destination)
    if args.source.name == "footer_checkpoints":
        verify_footers(args.source)
    elif args.source.name == "verified_buffers":
        verify_buffers(args.source)
    elif args.source.name == "input_checkpoints":
        for filename in args.source.rglob("*.gz"):
            gzip_fingerprint(filename)
    elif args.source.is_file() and args.source.suffix == ".gz":
        gzip_fingerprint(args.source)
    else:
        parser.error("Unsupported compressed checkpoint directory")
