"""Exercise future new-block content sharing in private owners."""
from collections import Counter
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import stat
import sys
from tempfile import mkdtemp
import time

import pyarrow as pa
import pyarrow.parquet as pq

import inventory as census
from inventory import HERE, REQUIRE, probe, raw, identity

AXES = (("2010", 122988), ("2010", 187264))
BLOCKS = 4
POLICIES = {"direct0": frozenset(), "shared0": {"shared"},
            "alltype": {"shared", "facts", "clock", "contract", "envelope", "evidence_refs", "path_refs"}}
EXPECTED_SHA = {
    probe.CODEC: "b57d84579b85fb7cbdcaaecdcd45417829256021f8ff99f61e13f7d32822e30e",
    probe.ORIGINAL / "compact.py": "7786571189dbb84aa8d539f231dc0b5623408f5a3e58eaf9f3ff91da2397942e",
    probe.WIRE / "wire_book.py": "dfc1d3fa4dbb7c9c331bc285e6868304a911b4868859162c189a45c5d77bbefa",
}


def use_original():
    for path, expected in EXPECTED_SHA.items():
        REQUIRE(sha256(probe.read(path)).hexdigest() == expected, "ORIGINAL_CODEC_VERSION_DRIFT")
    sys.path[:0] = [str(probe.ORIGINAL), str(probe.WIRE)]
    import compact
    from wire_book import WireBook
    spec = importlib.util.spec_from_file_location("_tech265_future_exact_C140", probe.CODEC)
    codec = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(codec)
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    return codec, compact, WireBook


def write_exclusive(path, data):
    REQUIRE(path.is_relative_to(HERE) and path.resolve() == path, "NEW_RESULT_PATH_ONLY")
    with path.open("xb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())


def save_json(path, value):
    write_exclusive(path, (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode())


def row_visit(store, codec):
    def visit(row):
        key = tuple(row[x] for x in codec.KEY)
        REQUIRE(key not in store, "CANONICAL_DUPLICATE_KEY")
        store[key] = (sha256(codec.fiscal.line(row)).hexdigest(), row["status"])
    return visit


def source_sample():
    approved, *_ = census.axes()
    picks, allowed = [], set()
    for key in AXES:
        row = approved[key]
        REQUIRE(row["complete_checked"], "USE_ACTUAL_ORIGINAL_CHECKED_SCOPE")
        _, _, blocks = census.inspect_scope(row)
        picked = []
        for item in blocks[:BLOCKS]:
            ref = item["commit"]
            cm = probe.document(Path(ref["path"]), ref)
            allowed.add(Path(ref["path"]))
            for pin in tuple(cm["tables"].values())+(cm["window"],):
                allowed.add(Path(pin["path"]))
            picked.append((item["offset"], cm))
        picks.append((key, picked))
    return picks, allowed


def audit(sources):
    def gate(event, args):
        if event.startswith("socket.") or event in {"fcntl.flock", "fcntl.lockf"}:
            raise PermissionError("PRIVATE_PUBLISH_NO_NETWORK_OR_LEASE")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path.is_relative_to(probe.PROJECT) and not path.is_relative_to(HERE):
                if args[2] & (os.O_RDWR | os.O_WRONLY | os.O_CREAT | os.O_TRUNC):
                    raise PermissionError("PRIVATE_PUBLISH_NO_ORIGINAL_WRITES")
                if path not in sources and path.suffix not in {".py", ".pyc"}:
                    raise PermissionError("PRIVATE_PUBLISH_NO_OTHER_DATA_BODY:" + str(path))
    sys.addaudithook(gate)


class Publisher:
    """Link only newly staged, exact typed bytes within a private same-volume pool."""
    def __init__(self, root, kinds):
        self.root, self.kinds = root, kinds
        self.root.mkdir()
        self.pool = root / "pool"
        if kinds:
            self.pool.mkdir()
        self.hits = Counter()
        self.paths = []

    def table(self, dest, name, ref):
        REQUIRE(dest.is_relative_to(self.root) and dest.resolve() == dest and dest.is_dir(), "ONLY_OWNED_PENDING_DIRECTORY")
        data = probe.read(Path(ref["path"]), ref)
        fresh = dest / (name + ".parquet")
        draft = dest / ("." + name + ".draft")
        write_exclusive(draft, data)
        draft_fd, _, size, _ = identity(draft, ref["bytes"])
        REQUIRE(draft_fd == self.root.stat().st_dev, "NEW_WRITER_SAME_VOLUME_REQUIRED")
        if name in self.kinds:
            anchor = self.pool / f'{name}.{ref["sha256"]}.{size}'
            try:
                os.link(draft, anchor, follow_symlinks=False)
            except FileExistsError:
                meta = anchor.lstat()
                REQUIRE(anchor.resolve() == anchor and stat.S_ISREG(meta.st_mode)
                        and meta.st_dev == draft_fd and meta.st_size == size, "PRIVATE_CONTENT_ANCHOR_WRONG_TYPE_OR_VOLUME")
                REQUIRE(probe.read(anchor, ref) == data, "PRIVATE_CONTENT_ANCHOR_DRIFT")
                self.hits[name] += 1
            os.link(anchor, fresh, follow_symlinks=False)
        else:
            os.link(draft, fresh, follow_symlinks=False)
        draft.unlink()
        return ref | {"path": str(fresh)}

    def close_block(self, offset, owner, commit, codec, compact, book, window):
        final = owner / offset
        REQUIRE(not final.exists(), "COMMIT_PUBLISHED_PATH_ALREADY_EXISTS")
        pending = owner / (".pending-" + offset)
        pending.mkdir()
        refs = {kind:self.table(pending, kind, pin) for kind, pin in commit["tables"].items()}
        compact.read_committed(codec, commit | {"tables": refs}, pending, book, window, absorb=True)
        published = commit | {"tables": {k: ref | {"path": str(final/(k+".parquet"))} for k, ref in refs.items()}}
        save_json(pending / "COMMIT.json", published)
        pending.rename(final)
        return final


def allocation(root):
    paths = [p for p in root.rglob("*") if p.is_file()]
    inodes = { (st.st_dev, st.st_ino): st.st_blocks*512 for st in map(Path.stat,paths) }
    return {"attributed_allocated_bytes":sum(inodes.values()), "actual_paths":len(paths), "actual_inodes":len(inodes),
            "direntry_allocation_included":False}


def exercise_variant(run, policy, picks, codec, compact, book_type):
    driver = Publisher(run/policy, POLICIES[policy])
    final, digest, expected_self = {}, Counter(), {}
    rows_by_block = {}
    for (year, native), cases in picks:
        label = f"{year}-{native}"
        owner = driver.root / label
        owner.mkdir()
        original_window = cases[0][1]["window"]
        location = owner/"coordinate_window.parquet"
        write_exclusive(location, probe.read(Path(original_window["path"]), original_window))
        window_pin = original_window | {"path":str(location)}
        window = codec.Window(codec.table_from_pin(window_pin, "window", 16<<20))
        producer_book, consumer_book = book_type(codec), book_type(codec)
        for offset, payload in cases:
            REQUIRE(payload["window"] == original_window, "PREVIOUS_NATIVE_WINDOW_NOT_EXACT")
            published = driver.close_block(offset, owner, payload | {"window":window_pin}, codec, compact, producer_book, window)
            proof = probe.document(published/"COMMIT.json")
            REQUIRE(proof["binding"] == payload["binding"] and proof["canonical"] == payload["canonical"],
                    "ORIGINAL_BINDING_OR_CANONICAL_DIGEST_CHANGED")
            checked = {}
            keys, states = compact.read_committed(codec, proof, published, consumer_book, window, absorb=True,
                                                   visit=row_visit(checked, codec))
            REQUIRE(keys == set(checked) and not set(checked).intersection(final), "FINAL_ORIGINAL_UNIQUE_KEYS_REQUIRED")
            final.update(checked)
            digest.update(states)
            expected_self[(label,offset)] = proof["canonical"]
            rows_by_block[(label,offset)] = checked
    return {"allocation": allocation(driver.root), "pool_hits":dict(driver.hits), "checksums_by_block":expected_self,
            "keys":len(final), "states":dict(digest), "private_row_fingerprints":rows_by_block}


def rejects_missing_owner(run, picks, codec, compact, book_type):
    year, native = picks[0][0]
    owner = run / "direct0" / f"{year}-{native}"
    cases = picks[0][1]
    book = book_type(codec)
    old_path = owner/cases[0][0]
    oldest = probe.document(old_path/"COMMIT.json")
    window = codec.Window(codec.table_from_pin(oldest["window"], "window", 16<<20))
    compact.read_committed(codec, oldest, old_path, book, window, absorb=True)
    target = owner/cases[1][0]
    actual = probe.document(target/"COMMIT.json")
    copied = run/"negative-missing-cross-block-assets"
    copied.mkdir()
    child = copied/cases[1][0]
    child.mkdir()
    original_assets = pq.read_table(actual["tables"]["shared"]["path"], use_threads=False)
    REQUIRE(original_assets.num_rows > 0, "NEGATIVE_CASE_REQUIRES_NONEMPTY_REAL_ASSETS")
    new_refs = {}
    for kind,pin in actual["tables"].items():
        path = child/(kind+".parquet")
        if kind=="shared":
            new_refs[kind] = codec.write_parquet(path, pa.Table.from_pylist([],schema=compact.ASSETS))
        else:
            write_exclusive(path, probe.read(Path(pin["path"]), pin))
            new_refs[kind] = pin | {"path":str(path)}
    try:
        compact.read_committed(codec, actual | {"tables":new_refs}, child, book, window, absorb=True)
    except ValueError as failure:
        REQUIRE(str(failure) == "TYPED_NATIVE_ASSET_REFERENCE", "UNEXPECTED_MISSING_SHARED_WIRE_REFUSAL:"+str(failure))
        return {"symbolic_asset_omission_error": str(failure), "omitted_nonempty_asset_rows":original_assets.num_rows,
                "native":native, "block":cases[1][0], "same_key_boundaries":True,
                "minimum_reader_change":"A verified typed content-ID resolver bound to a separate asset manifest in the new COMMIT; preserve local namespace, uniqueness and canonical decode."}
    raise ValueError("UNMODIFIED_ORIGINAL_READER_ACCEPTED_MISSING_LOCAL_ASSETS")


def main():
    picks, allow = source_sample()
    source_stats = {p:p.lstat() for p in allow}
    audit(allow)
    codec, compact, book_type = use_original()
    run = Path(mkdtemp(prefix="actual-",dir=HERE)).resolve()
    result = {}
    anchor = None
    for policy in POLICIES:
        began = time.monotonic()
        row = exercise_variant(run,policy,picks,codec,compact,book_type)
        check = (row.pop("private_row_fingerprints"), row.pop("checksums_by_block"))
        if anchor is None:
            anchor = check
        REQUIRE(anchor == check, "FUTURE_SHARE_PER_KEY_CANONICAL_VALUE_OR_STATE_DRIFT")
        result[policy] = row | {"bytes_per_key":row["allocation"]["attributed_allocated_bytes"]/row["keys"],
                                "canonical_key_comparison_count":row["keys"],"mismatches":0,"seconds_one_run":time.monotonic()-began}
    first,second=(run/"shared0"/f"{y}-{n}"/picks[i][1][1][0]/"shared.parquet" for i,(y,n) in enumerate(AXES))
    REQUIRE(first.samefile(second), "PHYSICAL_SHARED_INODE_NOT_OBSERVED")
    negative = rejects_missing_owner(run,picks,codec,compact,book_type)
    REQUIRE(all((s.st_ino,s.st_nlink,s.st_size,s.st_mtime_ns)==
                (p.lstat().st_ino,p.lstat().st_nlink,p.lstat().st_size,p.lstat().st_mtime_ns) for p,s in source_stats.items()),
            "ORIGINAL_DERIVED_TREE_CHANGED")
    closed = {"status":"PASS_PRIVATE_FUTURE_EXACT_SHARED_INODE_PUBLICATION_AND_C140_PER_KEY",
              "scope":[{"year":y,"native":n,"blocks":[b for b,_ in rows]} for (y,n),rows in picks],
              "variants":result, "actual_linked_nonempty_shared_inode":first.stat().st_ino,
              "duplicate_shared_distinct_private_paths":[str(first),str(second)],"original_reader_negative":negative,
              "new_formula_calls":0,"raw_market_bodies_opened":0,"production_lock_opened":False,
              "original_payload_bytes_or_inode_modified":0,"whole_bundle_recompression":False}
    save_json(run/"RESULT.json",closed)
    print(run/"RESULT.json")


if __name__ == "__main__":
    main()
