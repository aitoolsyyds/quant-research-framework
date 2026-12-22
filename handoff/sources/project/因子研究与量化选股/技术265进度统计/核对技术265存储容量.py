"""Read current committed storage metadata without opening price or factor tables."""

from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
from zoneinfo import ZoneInfo
from datetime import datetime


HERE = Path(__file__).resolve().parent
PROGRESS = HERE / "技术265进度_当前.json"
RESERVE = 8 * 2**30


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def measure(row):
    output = Path(row["output"]).resolve(strict=True)
    volume = HERE.stat().st_dev
    need(output.is_relative_to(HERE.parent.parent) and output.stat().st_dev == volume,
         f"Output outside the project volume: {output}")
    native = str(row["native"])
    ownership = output / native
    commits = sorted(ownership.glob("block_*/COMMIT.json"))
    if not commits:
        commits = sorted(output.glob("block_*/COMMIT.json"))
    keys = 0
    members = {}
    metadata = {}
    for path in commits:
        payload = path.read_bytes()
        commit = json.loads(payload)
        need(str(commit["native"]) == native and len(commit["tables"]) == 7,
             f"COMMIT ownership or table count differs: {path}")
        keys += commit["keys"]
        for record in [*commit["tables"].values(), commit["window"]]:
            member = Path(record["path"])
            need(member.is_relative_to(output) and member.resolve() == member,
                 f"COMMIT member outside its output: {member}")
            info = member.stat()
            need(stat.S_ISREG(info.st_mode) and info.st_size == record["bytes"] and info.st_dev == volume,
                 f"COMMIT member size differs: {member}")
            identity = info.st_dev, info.st_ino
            value = (info.st_size, info.st_blocks * 512, info.st_dev)
            need(members.setdefault(identity, value) == value, f"COMMIT member changed during read: {member}")
        need(path.read_bytes() == payload, f"COMMIT metadata changed during read: {path}")
        info = path.stat()
        metadata[(info.st_dev, info.st_ino)] = (info.st_size, info.st_blocks * 512, info.st_dev)
    need(keys == row["keys"] > 0, f"COMMIT key total differs: {output}")
    return keys, members, metadata


def run():
    started = datetime.now(ZoneInfo("Australia/Melbourne"))
    raw = PROGRESS.read_bytes()
    progress = json.loads(raw)
    done = progress["calculation_complete"]
    remaining = progress["denominator"]["keys"] - done["keys"]
    by_year = defaultdict(lambda: {"security_years": 0, "keys": 0, "logical_bytes": 0, "allocated_bytes": 0})
    seen = set()
    members = {}
    metadata = {}
    skipped = []
    for row in progress["computed_rows"]:
        scope = row["year"], row["native"]
        need(scope not in seen, f"Repeated completed scope: {scope}")
        seen.add(scope)
        try:
            keys, files, commits = measure(row)
        except (OSError, TypeError, ValueError, KeyError) as error:
            skipped.append({"year": row["year"], "native": row["native"], "keys": row["keys"], "error": str(error)})
            continue
        group = by_year[row["year"]]
        group["security_years"] += 1
        group["keys"] += keys
        group["logical_bytes"] += sum(value[0] for value in files.values())
        group["allocated_bytes"] += sum(value[1] for value in files.values())
        members.update(files)
        metadata.update(commits)
    need(len(seen) == done["security_years"], "Completed scope inventory differs")
    measured = sum(group["keys"] for group in by_year.values())
    need(measured and measured + sum(row["keys"] for row in skipped) == done["keys"], "Measured key total differs")
    disk = os.statvfs(HERE)
    available = disk.f_bavail * disk.f_frsize
    alloc = sum(row[1] for row in members.values())
    commit_alloc = sum(row[1] for row in metadata.values())
    need(PROGRESS.read_bytes() == raw, "Statistics snapshot changed. Retry with the new snapshot.")
    return {
        "status": "TECH265_COMMITTED_STORAGE_AND_CURRENT_LOCAL_DISK_METADATA_READBACK",
        "start_at": started.isoformat(),
        "end_at": datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "statistics_sha256": sha256(raw).hexdigest(),
        "source_statistics_at": progress["at"],
        "completed": done,
        "measured_security_years": len(seen) - len(skipped),
        "measured_keys": measured,
        "measured_logical_bytes_including_windows": sum(row[0] for row in members.values()),
        "measured_tables_and_windows_allocated_bytes": alloc,
        "measured_commit_json_allocated_bytes": commit_alloc,
        "unique_file_inodes": len(members) + len(metadata),
        "scope_by_year": dict(by_year),
        "unmeasured_scopes": skipped,
        "available_on_project_volume_bytes": available,
        "original_execution_free_byte_floor": RESERVE,
        "remaining_keys": remaining,
        "attributed_allocated_bytes_per_measured_key": (alloc + commit_alloc) / measured,
        "available_bytes_per_remaining_key_at_execution_floor": max(0, available - RESERVE) / remaining,
        "same_sample_mix_remaining_allocation_scenario_bytes": round(remaining * (alloc + commit_alloc) / measured),
        "table_payload_reads": 0,
        "limitations": ["APFS extent sharing is unmeasured", "Other stages, logs and temporary outputs are excluded",
                        "Observed keys are not a representative forecast of full history"],
    }


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
