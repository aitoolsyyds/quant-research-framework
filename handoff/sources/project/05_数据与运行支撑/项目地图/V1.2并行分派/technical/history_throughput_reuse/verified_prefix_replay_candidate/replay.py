"""Private test of SHA-checked replay of a previously validated C140 commit prefix."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

PARTITION_CAP = 128 << 20
MEMBERS = {"facts", "clock", "contract", "envelope", "evidence_refs", "path_refs", "shared"}


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(value):
    return sha256(wire(value)).hexdigest()


def content(path, ref, cap):
    need(path.resolve() == path and str(path) == ref["path"] and type(ref["bytes"]) is int
         and 0 <= ref["bytes"] <= cap and path.stat().st_size == ref["bytes"], "EXACT_MEMBER_PATH_AND_SIZE")
    with path.open("rb") as source:
        raw = source.read(ref["bytes"] + 1)
    need(len(raw) == ref["bytes"] and sha256(raw).hexdigest() == ref["sha256"], "EXACT_COMMITTED_MEMBER_SHA")
    return raw


def grid(native, days, catalog):
    return {(d, f"SHARADAR:{native}", s, c) for d in days for s, c in catalog}


def read_shared(commit, folder, window):
    """Verify every original physical member and footer; only decode the shared Arrow table."""
    pins = commit["tables"]
    need(set(pins) == MEMBERS and sum(r["bytes"] for r in pins.values()) <= PARTITION_CAP, "EXACT_COMPACT_MEMBER_SET_AND_CAP")
    declared = window.arrow_bytes
    # A whole block is the largest unit held. Footer validation completes for
    # every member before the shared Arrow table is decoded.
    shared_parquet = None
    read_bytes = 0
    for member, ref in pins.items():
        raw = content(folder / (member + ".parquet"), ref, PARTITION_CAP)
        read_bytes += len(raw)
        if member == "shared":
            shared_parquet = raw
        with pq.ParquetFile(pa.BufferReader(raw), pre_buffer=False) as reader:
            declared += sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups))
    need(declared <= PARTITION_CAP, "EXACT_COMPACT_PREDECODE_CAP")
    with pq.ParquetFile(pa.BufferReader(shared_parquet), pre_buffer=False) as shared:
        assets = shared.read(use_threads=False)
    return assets, read_bytes, declared


def replay_prefix(refs, authority, book, window, catalog):
    """Require a prior readback of this exact ordered prefix and the frozen original window."""
    need(not book.items and not book.groups and not book.pending and authority["ordered_commits"] == refs,
         "TRUSTED_ORDERED_PREFIX_REQUIRED")
    rows = []
    total_bytes = 0
    for ref, attested in zip(refs, authority["blocks"], strict=True):
        path = Path(ref["path"])
        commit = json.loads(content(path, ref, 1 << 20))
        identity = {k: commit[k] for k in ("canonical", "binding", "native", "dates", "window", "keys", "states")}
        need(attested["commit"] == ref and attested["identity"] == identity and commit["window"] == authority["window"]
             and commit["binding"] == authority["binding"] and commit["native"] == authority["native"],
             "PRIOR_FULL_CANONICAL_ATTESTATION_REQUIRED")
        keys = grid(commit["native"], commit["dates"], catalog)
        need(len(keys) == commit["keys"] == sum(commit["states"].values())
             and digest(sorted(keys)) == attested["grid_sha256"], "ORIGINAL_FROZEN_KEYS_AND_STATE_COUNTS_REQUIRED")
        assets, count, declared = read_shared(commit, path.parent, window)
        need(assets.schema.equals(book_asset_schema()), "ORIGINAL_SHARED_ARROW_SCHEMA")
        book.import_assets(assets.to_pylist())
        total_bytes += count
        rows.append((keys, commit["states"]))
    return rows, total_bytes


def book_asset_schema():
    # The original module owns the schema.
    from compact import ASSETS
    return ASSETS
