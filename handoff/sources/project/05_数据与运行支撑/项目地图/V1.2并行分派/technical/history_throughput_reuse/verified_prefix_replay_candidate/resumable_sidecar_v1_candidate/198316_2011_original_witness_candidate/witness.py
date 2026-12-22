"""Read committed 198316/2011 output through the original C140 reader."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from time import perf_counter

HERE = Path(__file__).resolve().parent
REFERENCE = HERE.parent / "195180_2013_original_witness_candidate/witness.py"
sys.path.insert(0, str(REFERENCE.parent))
if sha256(REFERENCE.read_bytes()).hexdigest() != "427751b8f5943f320ac51cc0ffbffaa951718f5399fbffcca927b9f2384ed8b7":
    raise ValueError("Original witness helpers changed")
from witness import ReadOnly, S, module, peak_rss, read_calendar, save

PROJECT = next(path for path in HERE.parents if path.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
ORIGINAL = GOAL / "technical2011_bucket44_v1"
LANE = GOAL / "technical2011_bucket44_queue_1_v1"
NATIVE = 198316
YEAR = "2011"
RUN = ORIGINAL / "runs" / str(NATIVE)
OWNER = RUN / str(NATIVE)
OFFSETS = list(range(248, 64, -4))
MISSING = list(range(64, -1, -4))
TABLES = {"clock", "contract", "envelope", "evidence_refs", "facts", "path_refs", "shared"}


def lineage(binding, request):
    """Bind the 46 prior commits to their four genuine original waits."""
    observed = {}
    for path in RUN.glob("RUN_*.jsonl"):
        events = [json.loads(line) for line in path.read_bytes().splitlines()]
        start = events[0]
        pid = start["pid"]
        assert start["event"] == "START" and start["binding"] == binding and pid not in observed
        observed[pid] = path, events
    phases = []
    for segment in range(1, 5):
        tag = f"{NATIVE}_segment{segment:03}"
        stage = LANE / "native" / tag
        launch, wait = (S.pin(stage / name) for name in ("compute.launch.json", "compute.exit.json"))
        started, stopped = S.load(launch), S.load(wait)
        pid = stopped["pid"]
        path, events = observed.pop(pid)
        commits = [entry for entry in events if entry["event"] == "BLOCK_COMMITTED"]
        assert started["pid"] == pid and started["identity"] == stopped["identity"]
        assert started["argv"][-3:] == [str(LANE / "recover.py"), "compute", tag]
        assert stopped["source"] == "OWN_SUBPROCESS_WAIT" and stopped["native_exit"] == int(segment == 4)
        assert [entry["offset"] for entry in commits] == OFFSETS[(segment-1)*12:segment*12]
        assert all((entry["keys"], entry["native"]) == (1264, NATIVE) for entry in commits)
        assert [entry["member"] for entry in events if entry["event"] == "BEFORE_OPEN"] == (request["parts"] if segment == 1 else [])
        receipt = LANE / "segments" / f"{tag}.json"
        row = {"launch":launch,"wait":wait,"producer_run":S.pin(path),"exit":stopped["native_exit"]}
        if segment < 4:
            row["partial_receipt"] = S.pin(receipt)
            result = S.load(row["partial_receipt"])
            assert result["pid"] == pid and result["native"] == NATIVE
            assert result["result"]["keys"] == segment * 12 * 1264 and not result["result"]["complete"]
        else:
            assert not receipt.exists()
            log = stage / "compute.log"
            assert log.read_text().endswith("ValueError: COMPACT_MEMBER_PATH\n")
            assert "temporary,book,win,absorb=False" in log.read_text()
            row["failure"] = S.pin(log)
        phases.append(row)
    assert not observed and not (LANE / "native" / str(NATIVE) / "check.exit.json").exists()
    return phases


def main():
    assert sys.flags.isolated and sys.flags.dont_write_bytecode and os.nice(0) >= 15 and len(sys.argv) == 2
    output = Path(sys.argv[1]).resolve()
    assert output.parent == HERE and output.name.startswith("run-") and output.is_dir()
    S.sealed_source(Path(S.__file__), "fa9c3285dcb6f607256e4d8add4baa033738912fb4a6ee2e45a2285563cee3da")
    queue = S.pin(LANE / "QUEUE.json")
    assert queue["sha256"] == "55c2f34c2f3727139c99018fca5d0cfa518160c6c5ec897aae99cd70dad68d23"
    assert [job for job in S.load(queue)["jobs"] if job["native"] == NATIVE] == [{"native":NATIVE,"dates":252,"keys":79632}]
    adapter_path = ORIGINAL / "adapter.py"
    adapter_sha = "6b81de4ab4b8576aa8ceafc02d7c8382b8e7dce45d61e6284965e6a06b92ec74"
    refs = [S.pin(OWNER / f"block_{offset:03}" / "COMMIT.json") for offset in OFFSETS]
    commits = [S.load(ref) for ref in refs]
    binding = commits[0]["binding"]
    assert binding == S.load(S.pin(RUN / "SCOPE.json")) and binding["scope"] == [NATIVE]
    assert set(OWNER.glob("block_*")) == {Path(ref["path"]).parent for ref in refs}
    draft, = OWNER.glob(".block_pending_*")
    draft_members = sorted(draft.iterdir())
    assert {path.name for path in draft_members} == {name + ".parquet" for name in TABLES}
    draft_stat = [(str(path),path.stat().st_ino,path.stat().st_size,path.stat().st_mtime_ns) for path in draft_members]
    assert not (OWNER / "READY.json").exists() and not (RUN / "READY.json").exists()
    window = commits[0]["window"]
    calendar = S.load(S.pin(ORIGINAL / "SCOPE_READY.json"))["calendar"]
    allowed = {OWNER / "coordinate_window.parquet", Path(calendar["path"])}
    for commit, ref in zip(commits, refs, strict=True):
        assert commit["native"] == NATIVE and commit["binding"] == binding and commit["window"] == window
        assert set(commit["tables"]) == TABLES
        for name, proof in commit["tables"].items():
            member = Path(ref["path"]).parent / (name + ".parquet")
            assert str(member) == proof["path"] and member.resolve() == member
            allowed.add(member)
    assert len(allowed) == 324
    audit = ReadOnly(output, allowed)
    sys.addaudithook(audit.audit)
    origin = module(adapter_path, "_original_198316_adapter", adapter_sha)
    annual, entry, book, _, request, spec, oracle, targets = origin.basis(NATIVE)
    days = targets[NATIVE]
    assert len(days) == 252 and request["calendar"] == calendar and request["component_keys"] == 79632
    assert (request["input_manifest_sha256"],request["target_sha256"]) == (binding["input"],binding["schedule"])
    assert not [row for row in oracle["expected_rows"] + oracle["stc_expected_rows"]
                if row["key"][1] == f"SHARADAR:{NATIVE}" and row["key"][0] in days]
    for offset, commit in zip(OFFSETS, commits, strict=True):
        assert commit["dates"] == days[offset:offset+4] and commit["keys"] == 1264
    phases = lineage(binding, request)
    clock = read_calendar(calendar, days, spec["appointments"])
    catalogue = S.load(request["component_catalog"])
    components = frozenset((row["source_id"], component) for row in catalogue["sources"] for component in row["components"])
    codec_pin = request["code"]["codec"]
    codec = module(Path(codec_pin["path"]), "_original_198316_codec", codec_pin["sha256"])
    scope = S.Scope(OWNER, NATIVE, YEAR, 1, request["production_profile"], binding, window, components)
    reader = annual.read_committed
    S.sealed_source(Path(reader.__code__.co_filename), S.COMPACT_SHA)
    started = perf_counter()
    witnessed = S.collect_original_witness(scope, refs, codec, book, reader)
    assert len(witnessed["blocks"]) == 46 and sum(witnessed["original_prefix_states"].values()) == 58144
    assert set(audit.opened) == {str(path) for path in allowed} and peak_rss() < 1 << 30
    assert draft_stat == [(str(path),path.stat().st_ino,path.stat().st_size,path.stat().st_mtime_ns) for path in draft_members]
    assert all(S.pin(Path(ref["path"])) == ref for ref in refs)
    check = save(output / "SCOPE_READBACK.json", {
        "scope":scope.document(),"queue":queue,"actual_old_phases":phases,"missing_offsets":MISSING,
        "missing_keys":21488,"old_keys":58144,"original_b_structure_keys":79632,"original_b_fixed_numeric_samples":0,
        "original_a_source":S.pin(Path(annual.__file__)),"original_b_source":S.pin(Path(entry.__file__)),
        "calendar":clock,"physical_body_paths":len(audit.opened),"draft_members_stat_only":draft_stat,
        "draft_original_commit":False,"draft_included":False,"wall_s":perf_counter()-started,
        "formal_credit":0,"production_started":False})
    attestation = save(output / "ORIGINAL_WITNESS.json", witnessed)
    print(json.dumps({"status":"PASS_ORIGINAL_C140_PREFIX_FULL_READBACK","attestation":attestation,"pid":os.getpid(),
                      "scope_check":check,"old_commit_count":46,"old_keys":58144,"missing_offsets":MISSING,
                      "production_lock_opened":False,"factor_calls":0,"formal_credit":0},ensure_ascii=False))


if __name__ == "__main__":
    main()
