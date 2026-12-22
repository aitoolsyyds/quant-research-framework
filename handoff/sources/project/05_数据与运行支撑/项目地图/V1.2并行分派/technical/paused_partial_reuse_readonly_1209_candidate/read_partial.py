"""Read the eight original TECH265 partial checkpoints using only metadata and process inventory."""
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = next(p for p in HERE.parents if p.name == "量化研究")
FACTOR = PROJECT / "因子研究与量化选股"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
TECH = HERE.parent
HISTORY = TECH / "history_throughput_reuse/verified_prefix_replay_candidate/resumable_sidecar_v1_candidate"
QUEUE = FACTOR / "V1.2全量验收/remaining_scopes_current.json"
STATUS = FACTOR / "技术265进度统计/技术265进度_当前.json"
BODIES = {".parquet", ".npz", ".npy", ".csv", ".gz", ".zip", ".zst", ".arrow", ".feather",
          ".lock", ".sqlite", ".sqlite3", ".pstats", ".db"}
PS = ["/bin/ps", "-axww", "-o", "pid=,ppid=,stat=,command="]
WITNESSES = {
    ("2010", 123074): TECH / "legacy_123074_2010_unreaped_readonly_candidate/private_original_readback/run-002/SEALED_READBACK.json",
    ("2010", 186049): TECH / "legacy_186049_2010_pure_code_readonly_candidate/private_original_readback/run-001/SEALED_READBACK.json",
    ("2010", 188096): HISTORY / "188096_2010_original_witness_candidate/SEALED_READBACK.json",
    ("2011", 198316): HISTORY / "198316_2011_original_witness_candidate/SEALED_READBACK.json",
    ("2013", 195180): HISTORY / "195180_2013_original_witness_candidate/SEALED_READBACK.json",
}


def need(value, message):
    if not value:
        raise ValueError(message)


def guard(event, args):
    if event == "subprocess.Popen":
        need(list(args[1]) == PS, "ONLY_OBSERVATIONAL_PROCESS_LIST")
    if event.startswith(("fcntl.", "socket.")) or event in {"os.kill", "os.killpg", "os.mkdir", "os.rename", "os.remove",
                                                            "os.unlink", "os.link", "os.symlink"}:
        raise PermissionError("PARTIAL_REUSE_READ_ONLY")
    if event == "open" and not isinstance(args[0], int):
        path = Path(os.fsdecode(args[0]))
        need(path.suffix.lower() not in BODIES, "NO_ORIGINAL_BODY_OR_LOCK_OPEN:" + str(path))
        need(not args[2] & (os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_RDWR | os.O_TRUNC),
             "NO_PARTIAL_REUSE_WRITES:" + str(path))


def metadata(path):
    need(path.resolve() == path and path.is_relative_to(PROJECT) and path.is_file(), "EXACT_METADATA_PATH:" + str(path))
    with path.open("rb") as stream:
        raw = stream.read(4 << 20)
        need(not stream.read(1), "METADATA_FILE_TOO_LARGE:" + str(path))
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}, raw


def read(path):
    ref, raw = metadata(path)
    return ref, json.loads(raw)


def checked(ref):
    found, doc = read(Path(ref["path"]))
    need(found == ref, "PINNED_METADATA_MOVED:" + ref["path"])
    return doc


def body_stat(path, declared=None):
    info = path.lstat()
    need(path.resolve() == path and stat.S_ISREG(info.st_mode) and info.st_nlink == 1
         and (declared is None or declared == info.st_size), "ORIGINAL_BODY_STAT_MISMATCH:" + str(path))
    return {"path": str(path), "bytes": info.st_size, "device": info.st_dev, "inode": info.st_ino}


def digest_days(days):
    return sha256(json.dumps(days, separators=(",", ":")).encode()).hexdigest()


def read_scope(row, inventory):
    output = Path(row["output"])
    year, native = row["year"], row["native"]
    leaf, owner = output / str(native), output.parent.parent
    need(output.parent.name == "runs" and leaf.resolve() == leaf and leaf.is_dir(), "EXACT_ORIGINAL_OUTPUT_OWNER")
    if owner.name == "technical_109467_2025_profile2g_v2":
        old_scope = Path(read(owner / "PLAN.json")[1]["old_owner"])
    else:
        old_scope = owner
    events_root = owner.with_name("technical2011_bucket44_queue_1_v1") if (year, native) == ("2011", 198316) else owner
    if old_scope == owner:
        selection = next((owner / name for name in ("PRODUCTION_RELEASE.json", "RELEASE.json") if (owner / name).is_file()), None)
    else:
        selection = owner / "EXECUTION_SELECTION.json"
    source_pins = {name: metadata(p)[0] for name, p in {
        "scope": output / "SCOPE.json", "recover": events_root / "recover.py", "owner_release": selection,
        "prespecified": old_scope / "PRESPECIFIED_READY.json",
    }.items() if p is not None and p.is_file()}
    scope = checked(source_pins["scope"])
    target_file = old_scope / "TARGETS.json"
    if not target_file.is_file():
        target_file = old_scope / "FULL_TARGETS.json"
    target_ref, target = read(target_file)
    days = target["targets"][str(native)]
    frozen = inventory[year][native]
    need(frozen["observations"] == len(days) and frozen["component_keys"] == row["frozen_keys"]
         and digest_days(days) == frozen["observation_dates_sha256"], "ORIGINAL_FROZEN_DATE_SET_CHANGED")
    need(scope["format"] == "NATIVE_SHARED_COMPACT_V1" and scope["scope"] == [native] and scope["chunk_days"] == 4,
         "ORIGINAL_COMPACT_SCOPE_CHANGED")

    prespecified = checked(source_pins["prespecified"])
    samples = [s for s in prespecified["samples"] if s["native"] == native]
    expected_cases = sum(len(s["source_ids"]) for s in samples)
    need(all(s["day"] in days for s in samples), "PRESPECIFIED_OUTSIDE_EXACT_FROZEN_YEAR")
    manifest_ref, manifest = read(leaf / "source_frame/window_manifest.json")
    fence_ref, boundary = read(leaf / "source_frame/BOUNDARY.json")
    frame = body_stat(leaf / "source_frame/window.parquet", manifest["parquet"]["bytes"])
    coordinate = body_stat(leaf / "coordinate_window.parquet")
    window_pin = None
    expected_scope = scope | {"native": native, "end": days[-1]}
    need(manifest["binding"] == expected_scope and boundary["boundary"]["native_id"] == native
         and boundary["boundary"]["qualification_target_sha256"] == scope["schedule"],
         "ORIGINAL_BOUND_WINDOW_METADATA_MISMATCH")

    blocks = []
    member_bytes = 0
    for path in sorted(leaf.glob("block_*/COMMIT.json")):
        ref, primary = read(path)
        offset = int(path.parent.name.removeprefix("block_"))
        need(path.parent.name == f"block_{offset:03d}" and offset % 4 == 0
             and primary["binding"] == scope and primary["native"] == native
             and primary["dates"] == days[offset:offset + 4] and primary["keys"] == len(primary["dates"]) * 316
             and sum(primary["states"].values()) == primary["keys"] and len(primary["tables"]) == 7,
             "COMMITTED_BLOCK_BINDING_OR_SHAPE:" + str(path))
        need(window_pin in (None, primary["window"]) and primary["window"]["path"] == coordinate["path"]
             and primary["window"]["bytes"] == coordinate["bytes"], "COMMITTED_WINDOW_PIN_MISMATCH")
        window_pin = primary["window"]
        member_bytes += sum(body_stat(path.parent / (name + ".parquet"), item["bytes"])["bytes"]
                            for name, item in primary["tables"].items()
                            if Path(item["path"]) == path.parent / (name + ".parquet"))
        need(all(Path(item["path"]) == path.parent / (name + ".parquet") for name, item in primary["tables"].items()),
             "COMMITTED_MEMBER_PATH_MISMATCH")
        blocks.append({"offset": offset, "keys": primary["keys"], "commit": ref})
    key_count = sum(item["keys"] for item in blocks)
    need(key_count == row["committed_keys_lower_bound"], "CURRENT_COMMIT_COUNT_CHANGED_SINCE_FORMAL_INVENTORY")
    offsets = [item["offset"] for item in blocks]
    full_offsets = list(range(0, len(days), 4))
    need(not offsets or offsets == full_offsets[-len(offsets):], "PARTIAL_PREFIX_MUST_BE_CONTIGUOUS_IN_ORIGINAL_REVERSE_ORDER")
    drafts = [{"path": str(entry), "commit_exists": (entry / "COMMIT.json").is_file()}
              for entry in sorted(leaf.glob(".block_pending_*"))]
    need(not any(item["commit_exists"] for item in drafts), "PENDING_DIRECTORY_MUST_STAY_OUTSIDE_COMMITTED_PREFIX")
    need(not (leaf / "READY.json").is_file() and not (output / "READY.json").is_file(), "ORIGINAL_READY_NOW_EXISTS")
    launches = []
    for record in sorted((events_root / "native").glob(f"{native}_segment*/compute.launch.json")):
        ref, value = read(record)
        launch = {"launch": ref, "pid": value["pid"], "recover": value["argv"][-3]}
        end = record.with_name("compute.exit.json")
        if end.is_file():
            end_ref, exit_row = read(end)
            need(exit_row["source"] == "OWN_SUBPROCESS_WAIT" and exit_row["pid"] == value["pid"]
                 and exit_row["identity"] == value["identity"], "ORIGINAL_OWN_WAIT_IDENTITY_MISMATCH")
            launch |= {"actual_wait": end_ref, "exit": exit_row["native_exit"], "reason": exit_row["reason"]}
        else:
            launch["actual_wait"] = None
        launches.append(launch)
    parent = []
    for name in ("STARTED.json", "LAUNCH.json", "DISPATCH.json"):
        p = events_root / name
        if p.is_file():
            ref, v = read(p)
            if "pid" in v:
                parent.append({"source": ref, "pid": v["pid"], "actual_parent_wait": None})
    return row | {"owner": str(owner), "original_native_driver_root": str(events_root), "read_only_sources": source_pins,
                  "frozen": frozen, "target": target_ref, "sample_coordinates": samples, "original_B_fixed_samples": expected_cases,
                  "original_B_structural_keys": row["frozen_keys"], "committed_metadata_keys": key_count, "blocks": blocks,
                  "physical_commit_member_bytes_stat_only": member_bytes, "pending_drafts_excluded": drafts,
                  "missing_offsets_descending": sorted(set(full_offsets) - set(offsets), reverse=True),
                  "remaining_keys": row["frozen_keys"] - key_count, "original_A_launches": launches, "recorded_parent": parent,
                  "existing_windows": {"manifest": manifest_ref, "boundary": fence_ref, "source_frame_stat": frame,
                                       "coordinate_window_stat": coordinate, "coordinate_original_pin": window_pin}}


def witness(row):
    source = WITNESSES.get((row["year"], row["native"]))
    if source is None:
        return None
    sealed_ref, sealed = read(source)
    authority = sealed.get("authority") or sealed.get("replay_pin") or sealed["candidate_readback_binding"]
    document = checked(authority)
    need(document["credit"] == 0, "EXISTING_WITNESS_MUST_HAVE_ZERO_FORMAL_CREDIT")
    document_commits = [x["commit"] for x in document["blocks"]]
    need(document_commits == [item["commit"] for item in reversed(row["blocks"])],
         "EXISTING_PRIOR_WITNESS_COMMIT_DIGEST_MISMATCH")
    waited = sealed.get("actual_wait") or document["original_supervisor_wait"]
    replay_wait = checked(waited)
    need(replay_wait["source"] == "ACTUAL_PARENT_WAIT" and replay_wait["native_exit"] == 0,
         "ORIGINAL_WITNESS_ACTUAL_WAIT_REQUIRED")
    return {"sealed": sealed_ref, "authority": authority, "previous_witness_wait": waited,
            "witness_pid": replay_wait["pid"], "commit_recheck": "exact previously witnessed digest and scope",
            "continued_production_granted": False}


def main():
    need(sys.flags.isolated and sys.flags.dont_write_bytecode, "RUN_WITH_ISOLATED_PYTHON")
    sys.addaudithook(guard)
    queue_ref, current = read(QUEUE)
    progress_ref, progression = read(STATUS)
    rows = current["technical265"]["partial_reuse_candidates"]
    need(len(rows) == 8 and sum(row["committed_keys_lower_bound"] for row in rows) ==
         current["technical265"]["partial_committed_keys_lower_bound"] == 191812,
         "ORIGINAL_PARTIAL_SUMMARY_CHANGED")
    scopes = {str(k): {j["native"]: j for j in read(GOAL / "technical_full_history_scope_v1" / (str(k) + ".json"))[1]["jobs"]}
              for k in sorted({row["year"] for row in rows})}
    reads = [read_scope(row, scopes) for row in rows]
    ps = subprocess.run(PS, check=True, capture_output=True, text=True).stdout
    processes = {int(r[0]): r[1:] for line in ps.splitlines() if len(r := line.strip().split(maxsplit=3)) == 4}
    for row in reads:
        known = {x["pid"] for x in row["original_A_launches"] + row["recorded_parent"]}
        markers = (row["owner"], row["original_native_driver_root"])
        row["observed_recorded_pids"] = [{"pid": pid, "state": processes[pid][1],
                                          "matches_original_owner": any(m in processes[pid][2] for m in markers)}
                                         for pid in sorted(known & processes.keys())]
        row["observed_exact_owner_processes"] = [{"pid": pid, "parent_pid": int(proc[0]), "state": proc[1]}
                                                for pid, proc in processes.items()
                                                if any(m.rstrip("/") + "/" in proc[2] for m in markers)]
        row["existing_verified_witness"] = witness(row)
        row["current_formal_rows"] = {name: [x for x in progression[name]
                                              if str(x["year"]) == row["year"] and x["native"] == row["native"]]
                                      for name in ("computed_rows", "accepted_rows", "zero_sample_rows")}
    need(metadata(QUEUE)[0] == queue_ref and metadata(STATUS)[0] == progress_ref, "SOURCE_QUEUE_OR_SCOPE_PROGRESS_CHANGED")
    return {"at": datetime.now().astimezone().isoformat(), "queue": queue_ref, "current_progress": progress_ref,
            "count": len(reads), "committed_keys": sum(r["committed_metadata_keys"] for r in reads),
            "rows": reads, "market_or_generated_body_opens": 0, "production_lock_opened": False,
            "signals_sent": False, "formal_writes": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
