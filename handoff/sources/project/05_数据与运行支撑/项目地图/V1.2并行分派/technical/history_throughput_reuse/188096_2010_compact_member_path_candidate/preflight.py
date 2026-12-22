"""Read archived 188096 CONTROL/COMMIT metadata and stat the owned outputs only."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[5]
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
GENERIC = GOAL / "technical_generic_scope_execution_v2"
SCOPE = GENERIC / "scopes/bucket_00/2010"
RUN = SCOPE / "runs/188096"
NATIVE = RUN / "188096"
LANE = GOAL / "technical_generic_execution_queue_v1/lane_0"
ACTION = LANE / "attempts/1796327617486731000_77760/actions/tech265.00.2010.native.188096"
ADAPTER = GOAL / "technical_bucket44_remaining_years_v1/2012/adapter.py"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
ANNUAL = PIPE / "technical_adapter/price265_full_native_adapter_v1/annual.py"
COMPACT = ANNUAL.with_name("compact.py")
CODEC = FACTOR / "研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140/codec.py"
MEMBERS = {"facts", "clock", "contract", "envelope", "evidence_refs", "path_refs", "shared"}
PS = ["/bin/ps", "-p", "48132,9994,48098", "-o", "pid=,lstart=,comm="]


def need(condition, message):
    if not condition:
        raise ValueError(message)


def fence(event, args):
    if event.startswith("socket.") or event.startswith("fcntl.") or event in {
        "os.remove", "os.rename", "os.mkdir", "os.rmdir", "os.link", "os.symlink", "os.system", "os.posix_spawn"
    }:
        raise PermissionError("188096_NO_MUTATION_OR_NETWORK:" + event)
    if event == "subprocess.Popen":
        need(args[1] == PS, "188096_ONLY_EXACT_PID_OBSERVATION")
    if event != "open" or isinstance(args[0], int):
        return
    path = Path(os.fsdecode(args[0]))
    mode = args[2] or 0
    need(not mode & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND),
         "188096_PREFLIGHT_READ_ONLY")
    need(path.suffix not in {".lock", ".parquet", ".npy", ".npz", ".gz", ".zst", ".arrow", ".csv"},
         "188096_NO_OUTPUT_OR_MARKET_BODY")
    need(not path.is_relative_to(FACTOR / "中控") and "198316" not in str(path) and "188808" not in str(path),
         "188096_NO_FORMAL_BOOK_OR_OTHER_NATIVE")


def read(path):
    raw = path.read_bytes()
    return raw, {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def document(path):
    raw, ref = read(path)
    return json.loads(raw), ref


def inode(path, *, regular):
    canonical = path.resolve(strict=True)
    st = path.lstat()
    is_type = stat.S_ISREG(st.st_mode) if regular else stat.S_ISDIR(st.st_mode)
    need(path.is_absolute() and path == canonical and is_type and os.path.samefile(path, canonical),
         "188096_CURRENT_ABSOLUTE_PATH_OR_INODE_MISMATCH:" + str(path))
    return {"path": str(path), "resolved": str(canonical), "device": st.st_dev, "inode": st.st_ino,
            "links": st.st_nlink, "bytes": st.st_size, "mtime_ns": st.st_mtime_ns,
            "birth_seconds": getattr(st, "st_birthtime", None), "same_file_as_resolved": True}


def actual_phase(segment, success):
    path = SCOPE / "native" / f"188096_segment{segment:03}"
    launch, launch_ref = document(path / "compute.launch.json")
    wait, wait_ref = document(path / "compute.exit.json")
    trace, trace_ref = read(path / "compute.log")
    need(launch["pid"] == wait["pid"] and launch["identity"] == wait["identity"] and
         launch["argv"][-3:] == [str(SCOPE / "recover.py"), "compute", path.name] and launch["rss_cap"] == 1 << 30
         and wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
         and wait["native_exit"] == (0 if success else 1) and wait["reason"] is None, "188096_WRONG_NATIVE_PARENT_WAIT")
    return {"launch": launch_ref, "wait": wait_ref, "log": trace_ref, **wait}, trace.decode()


def history():
    binding, binding_ref = document(RUN / "SCOPE.json")
    targets, targets_ref = document(SCOPE / "TARGETS.json")
    source, source_ref = document(SCOPE / "SCOPE_READY.json")
    expected, exp_ref = document(SCOPE / "EXPECTED_READY.json")
    fixed, fixed_ref = document(SCOPE / "PRESPECIFIED_READY.json")
    days = targets["targets"]["188096"]
    schedule = sha256(json.dumps({"188096": days}, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    need(binding["scope"] == [188096] and binding["schedule"] == schedule
         and targets["year"] == source["year"] == expected["year"] == "2010"
         and targets["bucket"] == source["bucket"] == expected["bucket"] == 0 and binding["chunk_days"] == 4
         and source["targets"] == targets_ref and source["prespecified"] == fixed_ref and len(days) == 252
         and days == sorted(set(days)), "188096_FROZEN_IDENTITY_OR_DATES_CHANGED")
    frozen_samples = [row for row in expected["expected_rows"] + expected["stc_expected_rows"]
                      if row["key"][1] == "SHARADAR:188096" and row["key"][0] in days]
    need(not frozen_samples and all("188096" not in json.dumps(sample) for sample in fixed["samples"]),
         "188096_FROZEN_SAMPLE_SCOPE_CHANGED")
    first, _ = actual_phase(1, True)
    second, trace = actual_phase(2, False)
    body, outer_ref = document(ACTION / "exit.json")
    outer_launch, outer_launch_ref = document(ACTION / "launch.json")
    need(body["pid"] == outer_launch["pid"] and body["identity"] == outer_launch["identity"]
         and body["native_exit"] == 1 and body["source"] == "OWN_SUBPROCESS_WAIT"
         and outer_launch["argv"][-4:] == ["native", "0", "2010", "188096"], "188096_WRONG_OUTER_FAILURE")
    need(f'File "{ANNUAL}", line 207, in run' in trace
         and "temporary,book,win,absorb=False" in trace
         and f'File "{COMPACT}", line 139, in read_committed' in trace
         and trace.rstrip().endswith("ValueError: COMPACT_MEMBER_PATH"),
         "188096_ORIGINAL_TRACE_NOT_NEW_DRAFT_PATH_CHECK")
    a1, a1_ref = document(SCOPE / "segments/188096_segment001.json")
    need(a1["native"] == 188096 and a1["pid"] == first["pid"] and a1["result"]["complete"] is False
         and a1["result"]["published"] == 12 and a1["result"]["keys"] == 15168
         and a1["result"]["opens"] == source["parts"] and not (SCOPE / "segments/188096_segment002.json").is_file(),
         "188096_EXPECTED_ORIGINAL_EARLY_STOP_OR_SECOND_SEGMENT_STATE_CHANGED")
    journals = {}
    for path in RUN.glob("RUN_*.jsonl"):
        content, ref = read(path)
        rows = [json.loads(line) for line in content.splitlines()]
        start = rows[0]
        need(start["event"] == "START" and start["binding"] == binding and start["pid"] not in journals,
             "188096_UNKNOWN_OR_DUPLICATED_RUN_JOURNAL")
        journals[start["pid"]] = (rows, ref)
    need(set(journals) == {first["pid"], second["pid"]}, "188096_EXPECTED_ONLY_TWO_ORIGINAL_JOURNALS")
    order = list(range(248, -1, -4))
    prefixes = []
    for phase in (first, second):
        rows, ref = journals[phase["pid"]]
        blocks = [row for row in rows if row["event"] == "BLOCK_COMMITTED"]
        need(all(row["keys"] == 1264 and row["native"] == 188096 for row in blocks), "188096_JOURNAL_GRID_CHANGED")
        prefixes.extend(row["offset"] for row in blocks)
        phase["journal"] = ref
        phase["journal_events"] = dict(Counter(row["event"] for row in rows))
        phase["last_event"] = rows[-1]
    need(prefixes == order[:22] and first["last_event"]["event"] == "SYNTHETIC_INTERRUPT_AFTER_COMMIT"
         and second["last_event"]["offset"] == 164 and "BEFORE_OPEN" not in second["journal_events"]
         and "VERIFIED_BUFFER_AND_FOOTER" not in second["journal_events"],
         "188096_JOURNAL_PREFIX_OR_D74_REOPEN_STATUS_CHANGED")
    return binding, days, order, prefixes, {
        "native_scope": binding_ref, "frozen_targets": targets_ref, "scope_carrier_metadata": source_ref,
        "fixed_expected": exp_ref, "fixed_sample_plan": fixed_ref, "fixed_samples_for_native": len(frozen_samples),
        "frozen_carrier_part_ref_count": len(source["parts"]), "original_first_segment_receipt": a1_ref,
        "first_native": first, "failed_second_native": second,
        "outer_failure": {"launch": outer_launch_ref, "wait": outer_ref, "exit": body["native_exit"], "pid": body["pid"]}}


def outputs(binding, days, offsets):
    native = inode(NATIVE, regular=False)
    initial = sorted(path.name for path in NATIVE.iterdir())
    name_to_off = {f"block_{offset:03}": offset for offset in offsets}
    need({name for name in initial if name.startswith("block_")} == set(name_to_off), "188096_PHYSICAL_PREFIX_NOT_EXACT")
    compact = []
    members = []
    window = None
    for name, off in name_to_off.items():
        folder = NATIVE / name
        commit, ref = document(folder / "COMMIT.json")
        need(commit["binding"] == binding and commit["native"] == 188096 and commit["dates"] == days[off:off + 4]
             and commit["keys"] == sum(commit["states"].values()) == 1264 and set(commit["tables"]) == MEMBERS
             and (window is None or window == commit["window"]), "188096_COMMIT_METADATA_MISMATCH:" + name)
        window = commit["window"]
        stats = {}
        for table, metadata in commit["tables"].items():
            expected = folder / (table + ".parquet")
            on_disk = inode(expected, regular=True)
            need(metadata["path"] == str(expected) and metadata["bytes"] == on_disk["bytes"]
                 and on_disk["device"] == native["device"], "188096_RETAINED_MEMBER_PATH_OR_LENGTH_DRIFT")
            stats[table] = {"declared": metadata, "current": on_disk}
            members.append(on_disk)
        compact.append({"commit": ref, "offset": off, "dates": commit["dates"], "keys": commit["keys"], "tables": stats})
    winstat = inode(NATIVE / "coordinate_window.parquet", regular=True)
    need(window["path"] == winstat["path"] and window["bytes"] == winstat["bytes"], "188096_COORDINATE_WINDOW_PATH_OR_BYTES_DRIFT")
    frame_root = NATIVE / "source_frame"
    frame_manifest, frame_ref = document(frame_root / "window_manifest.json")
    frame = inode(frame_root / "window.parquet", regular=True)
    frame_boundary, boundary_ref = document(frame_root / "BOUNDARY.json")
    need(frame_manifest["binding"] == binding | {"native": 188096, "end": days[-1]}
         and frame_manifest["parquet"]["bytes"] == frame["bytes"]
         and len(frame_manifest["natives"]) == 1
         and frame_manifest["natives"][0]["native"] == 188096 and len(frame_boundary["windows"]) > 0,
         "188096_OWNED_FRAME_METADATA_CHANGED")
    pending_dirs = [NATIVE / name for name in initial if name.startswith(".block_pending_")]
    need(len(pending_dirs) == 1, "188096_ORIGINAL_DRAFT_COUNT_CHANGED")
    pending = pending_dirs[0]
    pending_stat = inode(pending, regular=False)
    need({path.name for path in pending.iterdir()} == {s + ".parquet" for s in MEMBERS}
         and pending_stat["device"] == native["device"], "188096_PENDING_MEMBERS_NOT_EXACTLY_SEVEN_UNCOMMITTED_FILES")
    staged = {name: inode(pending / (name + ".parquet"), regular=True) for name in sorted(MEMBERS)}
    all_members = members + list(staged.values()) + [frame, winstat]
    need(len({(m["device"], m["inode"]) for m in all_members}) == len(all_members)
         and all(m["device"] == native["device"] and m["links"] == 1 for m in all_members)
         and sorted(path.name for path in NATIVE.iterdir()) == initial and not (NATIVE / "READY.json").is_file()
         and not (RUN / "READY.json").is_file(), "188096_PHYSICAL_IDENTITY_OR_FINAL_READY_CHANGED")
    return {"run_directory": inode(RUN, regular=False), "native_directory": native,
            "prefix_commits": compact, "prefix_members": len(members),
            "coordinate_window": {"declared": window, "current": winstat},
            "source_frame": {"manifest": frame_ref, "boundary": boundary_ref, "current": frame,
                             "declared_frame_rows": frame_manifest["natives"][0]["rows"]},
            "pending": {"directory": pending_stat, "tables": staged, "committed": False,
                        "current_total_bytes": sum(row["bytes"] for row in staged.values())},
            "unique_current_inode_files": len(all_members), "all_on_same_device": True,
            "ready_receipt_exists": False}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "188096_ISOLATED_PREVIEW_REQUIRED")
    sys.addaudithook(fence)
    binding, days, order, offsets, source = history()
    physical = outputs(binding, days, offsets)
    release, release_ref = document(SCOPE / "PRODUCTION_RELEASE.json")
    declared_code = {row["path"]: row for row in release["pins"]}
    sources = {}
    for path in (SCOPE / "recover.py", GENERIC / "recover.py", GENERIC / "generic.py", ADAPTER, ANNUAL, COMPACT, CODEC):
        raw, ref = read(path)
        pinned = declared_code.get(str(path))
        need(pinned == ref or (path == CODEC and pinned is None), "188096_ORIGINAL_CODE_PIN_DRIFT:" + str(path))
        sources[path.name if path.name != "recover.py" else str(path.relative_to(GENERIC))] = ref | {"direct_release_pin": pinned is not None}
    need("temporary,book,win,absorb=False" in ANNUAL.read_text()
         and "path==folder/(k+'.parquet') and path.resolve()==path" in COMPACT.read_text(),
         "188096_STATIC_FAILURE_BRANCH_CHANGED")
    proc = subprocess.run(PS, capture_output=True, text=True, check=False, timeout=5)
    need(proc.returncode in (0, 1) and not proc.stderr, "188096_PID_OBSERVATION_FAILED")
    remaining = [o for o in order if o not in offsets]
    chunk = binding["chunk_days"]
    retained_dates = sum(len(days[offset:offset + chunk]) for offset in offsets)
    remaining_dates = sum(len(days[offset:offset + chunk]) for offset in remaining)
    retained_keys = sum(row["keys"] for row in physical["prefix_commits"])
    need(retained_dates + remaining_dates == len(days) and retained_keys == retained_dates * 316,
         "188096_RETAINED_OR_REMAINING_FROZEN_ARITHMETIC")
    return {"status": "188096_NEW_DRAFT_PATH_CHECK_FAILED_RETAINED_PREFIX_METADATA_VERIFIED",
            "observed_at": datetime.now(timezone.utc).isoformat(), "scope": "tech265.00.2010", "native":188096,
            "historical": source, "physical": physical, "original_release": release_ref, "static_code": sources,
            "prefix": {"dates": retained_dates, "blocks": len(offsets), "keys": retained_keys, "offsets": offsets},
            "remaining": {"dates": remaining_dates, "blocks": len(remaining), "keys": remaining_dates * 316,
                          "next_offset": remaining[0], "next_dates": days[remaining[0]:remaining[0] + chunk],
                          "pending_offset_inferred_from_loop_and_last_commit": remaining[0],
                          "pending_offset_persisted_in_commit": False, "all_offsets": remaining},
            "target_total": {"dates": len(days), "keys": len(days)*316}, "old_pid_observation": {"returncode": proc.returncode,"rows":proc.stdout.splitlines()},
            "old_output_payload_opens": 0, "market_body_opens": 0, "production_lock_opened": False,
            "formal_book_read_or_written": False, "production_started": False, "formal_credit": 0}


if __name__ == "__main__":
    try:
        print(json.dumps(main(), ensure_ascii=False, indent=2))
    except (ValueError, OSError, KeyError, TypeError, AssertionError) as error:
        print(json.dumps({"status": "READ_ONLY_REFUSED_PRESERVE", "reason": str(error)}, ensure_ascii=False))
        raise SystemExit(2)
