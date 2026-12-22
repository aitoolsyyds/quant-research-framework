"""Read the 2010/188096 committed prefix through the original scope and C140 reader."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
HELPERS = HERE.parent / "195180_2013_original_witness_candidate/witness.py"
assert sha256(HELPERS.read_bytes()).hexdigest() == "427751b8f5943f320ac51cc0ffbffaa951718f5399fbffcca927b9f2384ed8b7"
sys.path.insert(0, str(HELPERS.parent))
from witness import ReadOnly, S, module, peak_rss, read_calendar, save

PLAN = HERE.parents[2] / "188096_2010_compact_member_path_candidate/ACTUAL_PREFLIGHT.json"
NATIVE = 188096


def draft_stat(draft):
    return [(path.name, path.stat().st_ino, path.stat().st_size, path.stat().st_mtime_ns)
            for path in sorted(draft.iterdir())]


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and os.nice(0) >= 15 and len(sys.argv) == 2
    out = Path(sys.argv[1]).resolve()
    assert out.parent == HERE and out.name.startswith("run-") and out.is_dir()
    preflight_pin = S.pin(PLAN)
    assert preflight_pin["sha256"] == "da9501079925d8ebc99c69b4dcb8a3363198a4677597a73ebba572d28109a7eb"
    plan = S.load(preflight_pin)
    evidence, history, sources = (plan[field] for field in ("physical", "historical", "static_code"))
    assert plan["scope"] == "tech265.00.2010" and plan["native"] == NATIVE
    owner = Path(evidence["native_directory"]["path"])
    files = evidence["prefix_commits"]
    refs = [row["commit"] for row in files]
    commits = [S.load(ref) for ref in refs]
    binding = S.load(history["native_scope"])
    offsets = [row["offset"] for row in files]
    missing = plan["remaining"]["all_offsets"]
    assert offsets == list(range(248, 160, -4)) and missing == list(range(160, -1, -4))
    assert {Path(ref["path"]).parent for ref in refs} == set(owner.glob("block_*"))
    assert not (owner / "READY.json").exists() and not (owner.parent / "READY.json").exists()
    draft = Path(evidence["pending"]["directory"]["path"])
    before = draft_stat(draft)
    assert len(before) == 7 and not (draft / "COMMIT.json").exists()
    window = evidence["coordinate_window"]["declared"]
    calendar = S.load(history["scope_carrier_metadata"])["calendar"]
    allow = {Path(calendar["path"]), Path(window["path"])}
    assert Path(window["path"]) == owner / "coordinate_window.parquet"
    for ref, commit in zip(refs, commits, strict=True):
        assert commit["window"] == window and commit["binding"] == binding and commit["native"] == NATIVE
        for table, descriptor in commit["tables"].items():
            path = Path(ref["path"]).parent / f"{table}.parquet"
            assert path == Path(descriptor["path"]) == path.resolve()
            allow.add(path)
    assert len(allow) == 156
    audit = ReadOnly(out, allow)
    sys.addaudithook(audit.audit)

    generic_ref = sources["generic.py"]
    scope_root = Path(history["scope_carrier_metadata"]["path"]).parent
    generic = module(Path(generic_ref["path"]), "_original_188096_generic", generic_ref["sha256"])
    assert S.pin(generic.SOURCE / "adapter.py")["sha256"] == sources["adapter.py"]["sha256"]
    adapter = generic.bound("adapter", scope_root)
    annual, entry, book, _, request, spec, oracle, targets = adapter.basis(NATIVE)
    days = targets[NATIVE]
    assert days == S.load(history["frozen_targets"])["targets"][str(NATIVE)] and len(days) == 252
    assert (request["year"], request["bucket"], request["components"], request["component_keys"]) == ("2010", 0, 316, 79632)
    assert request["calendar"] == calendar and request["target_sha256"] == binding["schedule"]
    assert request["input_manifest_sha256"] == binding["input"] and request["code"]["codec"]["sha256"] == sources["codec.py"]["sha256"]
    assert not [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if row["key"][1] == f"SHARADAR:{NATIVE}" and row["key"][0] in days]
    assert all(commit["dates"] == days[offset:offset+4] for commit, offset in zip(commits, offsets, strict=True))
    assert S.pin(Path(annual.__file__))["sha256"] == sources["annual.py"]["sha256"]
    clock = read_calendar(calendar, days, spec["appointments"])
    catalog_ref = request["component_catalog"]
    catalogue = S.load(catalog_ref)
    components = frozenset((row["source_id"], component) for row in catalogue["sources"] for component in row["components"])
    code = request["code"]["codec"]
    codec = module(Path(code["path"]), "_original_188096_codec", code["sha256"])
    scope = S.Scope(owner, NATIVE, "2010", 1, request["production_profile"], binding, window, components)
    reader = annual.read_committed
    S.sealed_source(Path(reader.__code__.co_filename), S.COMPACT_SHA)
    witnessed = S.collect_original_witness(scope, refs, codec, book, reader)
    assert len(witnessed["blocks"]) == 22 and sum(witnessed["original_prefix_states"].values()) == 27808
    assert set(audit.opened) == {str(path) for path in allow} and peak_rss() < 1 << 30
    assert before == draft_stat(draft) and all(S.pin(Path(ref["path"])) == ref for ref in refs)
    check = save(out / "SCOPE_READBACK.json", {
        "scope":scope.document(),"original_preflight":preflight_pin,"component_catalog":catalog_ref,
        "old_keys":27808,"remaining_keys":51824,"original_b_structure_keys":79632,"original_b_fixed_numeric_samples":0,
        "original_a_source":S.pin(Path(annual.__file__)),"original_b_source":S.pin(Path(entry.__file__)),
        "calendar":clock,"physical_body_paths":len(audit.opened),"draft_members_not_opened":before,
        "draft_included":False,"formal_credit":0,"production_started":False})
    attestation = save(out / "ORIGINAL_WITNESS.json", witnessed)
    print(json.dumps({"status":"PASS_ORIGINAL_C140_PREFIX_FULL_READBACK","attestation":attestation,"pid":os.getpid(),
                      "scope_check":check,"old_commit_count":22,"old_keys":27808,"missing_offsets":missing,
                      "production_lock_opened":False,"factor_calls":0,"formal_credit":0},ensure_ascii=False))


if __name__ == "__main__":
    main()
