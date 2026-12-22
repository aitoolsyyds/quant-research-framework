"""Read only the approved twelve original 186049 C140 commits, one window and calendar."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
TECH = HERE.parents[1]
SUPPORT = TECH/"history_throughput_reuse/verified_prefix_replay_candidate/resumable_sidecar_v1_candidate"
HELPERS = SUPPORT/"195180_2013_original_witness_candidate/witness.py"
assert sha256(HELPERS.read_bytes()).hexdigest() == "427751b8f5943f320ac51cc0ffbffaa951718f5399fbffcca927b9f2384ed8b7"
sys.path.insert(0, str(HELPERS.parent))
from witness import ReadOnly, S, module, peak_rss, read_calendar, save

PLAN = HERE.parent/"ACTUAL_PREVIEW_003.json"
PLAN_SHA = "f7ed27bd1535072bc636d0e376bb327f335b0848f96beb00f1dd041a356b1a47"
NATIVE = 186049
CONTROL = "tech265.01.2010/186049"


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and os.nice(0) == 19 and len(sys.argv) == 2
    out = Path(sys.argv[1]).resolve()
    assert out.parent == HERE and out.name.startswith("run-") and out.is_dir()
    assert S.pin(Path(S.__file__))["sha256"] == "fa9c3285dcb6f607256e4d8add4baa033738912fb4a6ee2e45a2285563cee3da"
    preflight = S.pin(PLAN)
    assert preflight["sha256"] == PLAN_SHA
    report = S.load(preflight)
    assert report["scope"] == CONTROL and report["market_or_D74_or_old_product_body_reads"] == 0
    original, metadata, calendar = (report[n] for n in ("old_execution", "frozen", "public_calendar_control"))
    blocks = original["retained_blocks"]
    offsets = [row["offset"] for row in blocks]
    assert offsets == list(range(80, 35, -4)) and original["missing_offsets"] == list(range(32, -1, -4))
    assert len(blocks) == 12 and original["retained_keys"] == 14220 and original["planned_keys"] == 25596
    owner = Path(original["native_owner"])/str(NATIVE)
    refs = [row["commit"] for row in blocks]
    commits = [S.load(ref) for ref in refs]
    binding = S.load(original["old_binding"])
    window = commits[0]["window"]
    assert Path(window["path"]) == owner/"coordinate_window.parquet"
    assert {Path(ref["path"]).parent for ref in refs} == set(owner.glob("block_*"))
    assert not (owner/"READY.json").exists() and not (owner.parent/"READY.json").exists()
    assert not list(owner.glob(".block_pending_*")) and not list(owner.glob(".frame_pending_*"))
    data = {Path(calendar["path"]), Path(window["path"])}
    metadata_before = {}
    for block, ref, commit in zip(blocks, refs, commits, strict=True):
        assert commit["binding"] == binding and commit["native"] == NATIVE and commit["window"] == window
        prior = {row["path"]: row for row in block["payload_metadata_only"]}
        for table, declared in commit["tables"].items():
            path = Path(ref["path"]).parent/(table+".parquet")
            assert path == Path(declared["path"]) == path.resolve() and declared["sha256"] == prior[str(path)]["declared_sha256"]
            stamp = path.stat()
            assert (stamp.st_dev, stamp.st_ino, stamp.st_size, stamp.st_mtime_ns) == tuple(
                prior[str(path)][key] for key in ("device", "inode", "bytes", "mtime_ns"))
            metadata_before[path] = (stamp.st_dev, stamp.st_ino, stamp.st_size, stamp.st_mtime_ns)
            data.add(path)
    assert len(data) == 86 and len(metadata_before) == 84
    assert window["bytes"] == original["coordinate_sidecar_metadata_only"]["bytes"]
    audit = ReadOnly(out, data)
    sys.addaudithook(audit.audit)

    generic_root = Path(metadata["generic_plan"]["path"]).parent
    generic = module(generic_root/"generic.py", "_original_186049_generic",
                     "4475e6fe158aab7f005e3e779c4a4ff123c6e25a04867036ad2e2f820775e024")
    assert S.pin(generic.SOURCE/"adapter.py")["sha256"] == "067f70086b70ef38ea5e31cb9ea77319f68a5d6db60036ad9c8a2ae1c642c87f"
    adapter = generic.bound("adapter", Path(metadata["approved_scope_metadata"]["path"]).parent)
    annual, entry, book, _, request, spec, oracle, targets = adapter.basis(NATIVE)
    days = targets[NATIVE]
    assert days == S.load(metadata["target_plan"])["targets"][str(NATIVE)] and len(days) == 81
    assert (request["year"], request["bucket"], request["components"], request["component_keys"]) == ("2010", 1, 316, 25596)
    assert request["calendar"] == calendar and request["target_sha256"] == binding["schedule"]
    assert request["input_manifest_sha256"] == binding["input"]
    assert not [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if row["key"][1] == "SHARADAR:186049" and row["key"][0] in days]
    assert all(commit["dates"] == days[offset:offset+4] for commit, offset in zip(commits, offsets, strict=True))
    S.sealed_source(Path(annual.__file__), S.ANNUAL_SHA)
    S.sealed_source(Path(annual.read_committed.__code__.co_filename), S.COMPACT_SHA)
    clock = read_calendar(calendar, days, spec["appointments"])
    catalogue = S.load(request["component_catalog"])
    components = frozenset((source["source_id"], name) for source in catalogue["sources"] for name in source["components"])
    codec_ref = request["code"]["codec"]
    codec = module(Path(codec_ref["path"]), "_original_186049_c140_codec", codec_ref["sha256"])
    scope = S.Scope(owner, NATIVE, "2010", 1, request["production_profile"], binding, window, components)
    attested = S.collect_original_witness(scope, refs, codec, book, annual.read_committed)
    assert len(attested["blocks"]) == 12 and sum(attested["original_prefix_states"].values()) == 14220
    assert set(audit.opened) == {str(path) for path in data} and peak_rss() < 1<<30
    assert all(S.pin(Path(ref["path"])) == ref for ref in refs)
    for path, prior in metadata_before.items():
        stamp = path.stat()
        assert (stamp.st_dev, stamp.st_ino, stamp.st_size, stamp.st_mtime_ns) == prior
    check = save(out/"SCOPE_READBACK.json", {
        "scope": scope.document(), "original_preflight": preflight, "component_catalog": request["component_catalog"],
        "old_keys": 14220, "remaining_keys": 11376, "original_b_structure_keys": 25596, "original_b_fixed_numeric_samples": 0,
        "original_a_source": S.pin(Path(annual.__file__)), "original_b_source": S.pin(Path(entry.__file__)),
        "C140_codec": codec_ref, "calendar": clock, "actual_reads": audit.opened, "physical_body_paths": len(audit.opened),
        "raw_vendor_body_reads": 0, "prepared_body_reads": 0, "source_frame_body_reads": 0, "draft_reads": 0,
        "peak_rss_bytes": peak_rss(), "formal_credit": 0, "production_started": False})
    actual = save(out/"ORIGINAL_WITNESS.json", attested)
    print(json.dumps({"status": "PASS_ORIGINAL_C140_PREFIX_FULL_READBACK", "attestation": actual,
                      "pid": os.getpid(), "scope_check": check, "old_commit_count": 12, "old_keys": 14220,
                      "missing_offsets": original["missing_offsets"], "production_lock_opened": False,
                      "factor_calls": 0, "formal_credit": 0}, ensure_ascii=False))


if __name__ == "__main__":
    main()
