"""Measure exact declared TECH265 payload reuse from sealed COMMIT metadata."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import probe

SNAPSHOT = probe.STATS / "snapshots/20261208T173418198279Z/SNAPSHOT.json"
SNAPSHOT_SHA = "1bfc724b1cfddb8f6c9fbb4a0ab49742e6ed05c6f7e3e8ea633c80286dbe24c7"
OLD_KEYS = 10277900
SATISFIED = 145
REQUIRE = probe.require


def raw(path, expected=None):
    value = probe.read(path, expected)
    return json.loads(value), {"path": str(path), "bytes": len(value), "sha256": sha256(value).hexdigest()}


def identity(path, size=None):
    st = path.lstat()
    REQUIRE(path.resolve() == path and stat.S_ISREG(st.st_mode) and (size is None or st.st_size == size),
            "EXPECTED_CANONICAL_COMMITTED_MEMBER_STAT")
    return st.st_dev, st.st_ino, st.st_size, st.st_blocks * 512


def axes():
    before, ref = raw(SNAPSHOT)
    REQUIRE(ref["sha256"] == SNAPSHOT_SHA, "145_SCOPE_ORIGINAL_SNAPSHOT_DRIFT")
    scoped = {}
    for row in before["records"]:
        if not row["complete_READY"] or row["committed_keys"] != row["target_keys"]:
            continue
        key = str(row["year"]), int(row["native"])
        found = scoped.setdefault(key, row)
        REQUIRE(row["output"] == found["output"], "CONFLICTING_COMPLETED_SCOPE_OWNER")
    REQUIRE(len(scoped) == SATISFIED and sum(r["committed_keys"] for r in scoped.values()) == OLD_KEYS,
            "EXACT_145_SCOPES_REQUIRED")
    latest, latestref = raw(probe.STATS / "技术265进度_当前.json")
    new = { (str(r["year"]), int(r["native"])): r for r in latest["computed_rows"] }
    for (year, native), old in scoped.items():
        current = new[year, native]
        REQUIRE(current["keys"] == old["committed_keys"], "CURRENT_RECORDED_SCOPE_KEYS_DRIFT")
        if current["output"] != old["output"]:
            active = latest["versioned_acceptance"][f"SHARADAR:{native}/{year}"]
            REQUIRE(current["historical_output"] == old["output"] and active["version"] == current["active_version"]
                    and active["active_ready"]["path"] == str(Path(current["output"]) / "READY.json")
                    and active["keys"] == current["keys"] and active["additional_structure_keys"] == 0,
                    "CURRENT_VERSION_REPLACEMENT_UNBOUND")
            raw(Path(active["intake"]["path"]), active["intake"])
            scoped[year, native] = old | {"output":current["output"], "ready":active["active_ready"]}
    return scoped, before, ref, latest, latestref


def inspect_scope(row):
    output = Path(row["output"])
    top, _ = raw(output / "READY.json", row["ready"])
    ready_ref, = top["natives"]
    nready, _ = raw(Path(ready_ref["path"]), ready_ref)
    REQUIRE(top["binding"] == nready["binding"] and nready["keys"] == top["keys"] == row["committed_keys"],
            "COMPLETE_NATIVE_SNAPSHOT_BINDING")
    days, controls, members, blocks = set(), {}, {}, []
    for control in (output / "READY.json", output / "SCOPE.json", Path(ready_ref["path"])):
        controls[control] = identity(control)
    for ref in nready["blocks"]:
        path = Path(ref["path"])
        REQUIRE(path.is_relative_to(output), "BLOCK_OUTSIDE_ACCEPTED_ROOT")
        commit, pin = raw(path, ref)
        REQUIRE(commit["binding"] == nready["binding"] and commit["native"] == row["native"]
                and not days.intersection(commit["dates"]) and commit["keys"] == 316 * len(commit["dates"])
                and len(commit["tables"]) == 7, "ORIGINAL_C140_COMMIT_SCOPE")
        days.update(commit["dates"])
        controls[path] = identity(path)
        blocks.append({"commit": pin, "offset": path.parent.name, "keys": commit["keys"],
                       "shared_sha256": commit["tables"]["shared"]["sha256"]})
        for kind, pin in [*commit["tables"].items(), ("window", commit["window"])]:
            member = Path(pin["path"])
            REQUIRE(member.is_relative_to(output) and member.name == ("coordinate_window.parquet" if kind=="window" else kind+".parquet"),
                    "ORIGINAL_COMMIT_MEMBER_OWNERSHIP")
            value = (kind, pin["sha256"], pin["bytes"], identity(member, pin["bytes"]))
            REQUIRE(members.setdefault(member, value) == value, "COMMIT_MEMBER_VERSION_CONFLICT")
    REQUIRE(len(days)*316 == top["keys"], "ORIGINAL_COMPLETED_DATE_GRID")
    return members, controls, blocks


def inventory():
    scoped, snapshot, ref, live, live_ref = axes()
    all_files, controls, groups, owners = {}, {}, defaultdict(list), []
    rollup = defaultdict(Counter)
    for (year, native), row in scoped.items():
        members, meta, blocks = inspect_scope(row)
        REQUIRE(not set(members).intersection(all_files) and not set(meta).intersection(controls),
                "TWO_COMPLETED_SCOPES_SHARE_LOGICAL_PATH")
        all_files.update(members)
        controls.update(meta)
        for path, (kind, digest, size, inode) in members.items():
            groups[(kind,digest,size)].append((str(path), inode))
        owners.append({"year":year,"native":native,"keys":row["committed_keys"],"output":row["output"],"blocks":blocks,
                       "is_native_B_checked_in_snapshot":row["complete_checked"]})
    shared = []
    for (kind, digest, size), refs in groups.items():
        source = {x[1][:2]:x[1][-1] for x in refs}
        a = rollup[kind]
        a["paths"] += len(refs)
        a["distinct_signatures"] += 1
        a["paths_in_duplicate_groups"] += len(refs) if len(refs)>1 else 0
        a["duplicate_logical_bytes"] += (len(refs)-1)*size
        a["actual_distinct_inodes"] += len(source)
        a["actual_attributed_allocated_bytes"] += sum(source.values())
        a["possible_exact_link_allocation_savings_bytes"] += sum(source.values())-min(source.values())
        if kind=="shared" and len(refs)>1:
            shared.append({"sha256":digest,"bytes":size,"paths_count":len(refs),"distinct_inodes":len(source),
                           "sources": [p for p,_ in refs]})
    group_alloc = {x[-1][:2]:x[-1][-1] for x in all_files.values()}
    meta_alloc = {x[:2]:x[-1] for x in controls.values()}
    REQUIRE(len(group_alloc) == sum(v["actual_distinct_inodes"] for v in rollup.values()),
            "CROSS_TYPE_ALREADY_SHARED_ALLOCATION_UNMEASURED")
    total=sum(group_alloc.values())+sum(meta_alloc.values())
    budget=probe.document(probe.REPORT)
    shared_savings=rollup["shared"]["possible_exact_link_allocation_savings_bytes"]
    all_savings=sum(v["possible_exact_link_allocation_savings_bytes"] for v in rollup.values())
    return {"status":"ACTUAL_COMMIT_SIGNATURE_AND_INODE_TECH265_CENSUS", "frozen_145":ref,"latest_progress":live_ref,
            "keys":OLD_KEYS,"scopes":len(scoped),"latest_complete_scopes":live["calculation_complete"]["security_years"],
            "latest_extra_scopes":[{"year":str(r["year"]),"native":r["native"],"keys":r["keys"]} for r in live["computed_rows"]
                                   if (str(r["year"]),int(r["native"])) not in scoped],
            "actual_payload_allocated_bytes":sum(group_alloc.values()),"actual_control_allocated_bytes":sum(meta_alloc.values()),
            "actual_total_attributed_allocated_bytes":total,"actual_attributed_bytes_per_key":total/OLD_KEYS,
            "shared_only_same_mix_hypothesis_bytes_per_key":(total-shared_savings)/OLD_KEYS,
            "all_exact_types_same_mix_hypothesis_bytes_per_key":(total-all_savings)/OLD_KEYS,
            "floor_bytes_per_remaining_key":budget["available_bytes_per_remaining_key_at_execution_floor"],
            "table_types":{k:dict(v) for k,v in rollup.items()},"duplicate_shared_groups":sorted(shared,key=lambda g:(-g["paths_count"],g["sha256"])),
            "owners":owners,"table_payload_reads":0,"old_disk_writes":0,"scope_acceptance_expanded":False}


if __name__ == "__main__":
    print(json.dumps(inventory(),ensure_ascii=False,indent=2))
