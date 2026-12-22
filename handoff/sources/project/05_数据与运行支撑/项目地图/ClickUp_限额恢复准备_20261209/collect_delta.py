"""Collect newer local receipts without replacing the previously sealed ClickUp plan."""
from collections import defaultdict
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from build import CONTROLLER, DOC, HERE, LIST, MAP, PAGE, ROOT, WORKSPACE


def reference(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(path):
    return json.loads(path.read_bytes())


def allowed_tasks():
    roots = read(MAP / "2026-12-05/remote_tasks.json")
    features = read(MAP / "2026-12-05/制作规格/148项功能规格与原生任务映射.json")
    return {record.get("feature_id", record.get("key")): record["task_id"] for record in roots + features}


def verify_evidence(proof, archives):
    source = Path(proof["path"])
    if source.resolve() != source or not source.is_relative_to(ROOT):
        raise ValueError("evidence path outside the project")
    if source.is_file() and reference(source) == proof:
        return proof
    archive = archives.get((str(source), proof["sha256"]))
    if archive is None:
        raise ValueError("evidence path or digest changed")
    snapshot = Path(archive["path"])
    if (snapshot.resolve() != snapshot or not snapshot.is_relative_to(ROOT)
            or (archive["sha256"], archive["bytes"]) != (proof["sha256"], proof["bytes"])
            or reference(snapshot) != archive):
        raise ValueError("archived evidence does not match the original receipt")
    return archive


def checks(row, allowed, archives):
    ids = row["task_ids"]
    if not ids or any(allowed.get(key) != task for key, task in ids.items()):
        raise ValueError("unmapped task ID")
    if not row.get("scope") or not row["evidence"]:
        raise ValueError("scope or evidence missing")
    return ids, [verify_evidence(proof, archives) for proof in row["evidence"]]


def collect():
    stamp = datetime.now(ZoneInfo("Australia/Melbourne"))
    prior = HERE / "PLAN.json"
    plan = read(prior)
    known = {item["path"]: item for item in plan["queue_records"]}
    tasks = allowed_tasks()
    archive_file = HERE / "EVIDENCE_ARCHIVES.json"
    archived = read(archive_file) if archive_file.is_file() else []
    archives = {(item["original"]["path"], item["original"]["sha256"]): item["archive"] for item in archived}
    additions = defaultdict(list)
    unresolved = []
    selected = []
    for path in sorted((MAP / "待同步").glob("2026-12-09_V1.2_*.json")):
        ref = reference(path)
        if known.get(ref["path"]) == ref:
            continue
        new = read(path)
        updates = new.get("updates")
        if not isinstance(updates, list) or new.get("workspace_id") != WORKSPACE or new.get("list_id") != LIST:
            unresolved.append({"record": ref, "reason": "different local receipt layout or scope"})
            continue
        try:
            if new["controller_chat"] != CONTROLLER or new["status_page_id"] != PAGE:
                raise ValueError("wrong current controller or status page")
            voted = datetime.fromisoformat(new["at"])
            if voted.utcoffset() is None or voted > stamp:
                raise ValueError("receipt time missing or in the future")
        except (ValueError, KeyError, TypeError, OSError) as error:
            unresolved.append({"record": ref, "reason": str(error)})
            continue
        valid_count = 0
        for index, row in enumerate(updates):
            try:
                ids, evidence = checks(row, tasks, archives)
            except (ValueError, KeyError, TypeError, OSError) as error:
                unresolved.append({"record": ref, "update_index_zero_based": index, "reason": str(error)})
                continue
            valid_count += 1
            for feature, task in ids.items():
                additions[task].append({"scope": row["scope"], "event_at": new["at"], "local_record": ref,
                                        "feature": feature, "evidence": evidence})
        if valid_count == len(updates) and valid_count:
            selected.append(ref)
    objects = []
    for task, rows in sorted(additions.items()):
        rows.sort(key=lambda row: (datetime.fromisoformat(row["event_at"]), row["local_record"]["path"]))
        fragments = []
        for row in rows:
            references = "\n".join(f'- {Path(item["path"]).relative_to(ROOT)} · SHA-256 `{item["sha256"]}`'
                                   for item in row["evidence"])
            fragments.append(f'{row["event_at"]}，{row["scope"]}\n\n{references}')
        objects.append({"task_id": task, "marker": f"V1.2-LOCAL-DELTA-{stamp:%Y%m%d-%H%M%S}/{task}",
                        "local_rows": rows, "merge": "\n\n".join(fragments)})
    return {"status": "LOCAL_CLICKUP_DELTA_READY_FOR_FRESH_REMOTE_READ",
            "snapshot_aedt": stamp.isoformat(), "controller": CONTROLLER,
            "workspace_id": WORKSPACE, "list_id": LIST, "original_plan": reference(prior),
            "original_last_verified": plan["last_verified"], "status_page": {"document_id": DOC, "page_id": PAGE},
            "tasks": objects, "additional_raw_records_for_review": unresolved,
            "local_records_absorbed": selected, "remote_calls_executed": 0}


if __name__ == "__main__":
    packet = collect()
    stamp = datetime.fromisoformat(packet["snapshot_aedt"])
    destination = HERE / f"DELTA_{stamp:%Y%m%d_%H%M%S_%f}.json"
    with destination.open("x", encoding="utf-8") as output:
        json.dump(packet, output, ensure_ascii=False, indent=2)
        output.write("\n")
    assert read(destination) == packet
    print(json.dumps({"delta": reference(destination), "absorbed": len(packet["local_records_absorbed"]),
                      "task_count": len(packet["tasks"]),
                      "manual_source_records": len(packet["additional_raw_records_for_review"])}))
