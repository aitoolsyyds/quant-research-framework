"""Search existing 01/05 metadata without altering or extending the frozen replay."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
BOARD = HERE.parents[1]
SOURCE = HERE / "financial_replay.json"
INTAKE_FIELDS = {"ingested_at", "received_at", "actual_ingested_at", "actual_received_at",
                 "source_received_at", "receipt_at", "first_ingested_at", "project_ingested_at",
                 "consumed_at"}
ID_FIELDS = {"native", "native_id", "permaticker", "security_id", "instrument_id", "issuer_native_id"}


def pin(path, blob):
    return {"path": str(path), "bytes": len(blob), "sha256": sha256(blob).hexdigest()}


def evidence_keys(report):
    natives, keys = set(), set()
    for sid, case in report["case_replay"].items():
        natives.add(sid.split(":")[-1])
        keys.add(sid)
        keys.update((case["binding"]["cusips"] or "").split())
        for side in case["prepared_rows_and_notice_scope"]:
            for row in side["visible_versions_at_requested_carrier_in_frozen_tapes"]:
                keys.add(f"D73:{row['prepared_part']}:{row['physical_ordinal']}:revenueusd")
                keys.add(row["body_pins"]["facts"]["sha256"])
            for notice in side["active_notices"]:
                keys.update((notice["locator"], notice["row_sha256"]))
    return natives, {key.upper() for key in keys}


def walk(value, pointer, natives, identity, clocks):
    if isinstance(value, list):
        for i, item in enumerate(value):
            walk(item, f"{pointer}/{i}", natives, identity, clocks)
    elif isinstance(value, dict):
        for key, item in value.items():
            path = f"{pointer}/{key}"
            if key in ID_FIELDS and str(item) in natives:
                identity.add(f"SHARADAR:{item}")
            if key in INTAKE_FIELDS and isinstance(item, str):
                try:
                    clock = datetime.fromisoformat(item)
                except ValueError:
                    continue
                clocks.append({"pointer": path, "field": key, "timestamp": item,
                               "explicit_timezone": clock.utcoffset() is not None})
            else:
                walk(item, path, natives, identity, clocks)


def scan():
    source_bytes = SOURCE.read_bytes()
    natives, keys = evidence_keys(json.loads(source_bytes))
    matcher = re.compile(r"(?<![0-9A-Z])(?:" + "|".join(map(re.escape, sorted(keys))) + r")(?![0-9A-Z])")
    command = ["rg", "--files", "--max-filesize", "2M", "-g", "*.json", "-g", "!**/raw/**",
               "-g", "!**/captured/**", "-g", "!**/captured_basis/**",
               str(ROOT / "01_投资目标与研究"), str(BOARD / "research")]
    paths = sorted(Path(path) for path in subprocess.check_output(command, text=True).splitlines())
    assert paths
    index, matched, unreadable = [], [], []
    for path in paths:
        try:
            blob = path.read_bytes()
        except OSError as error:
            unreadable.append({"path": str(path), "error": str(error)})
            continue
        record = pin(path, blob)
        index.append(record)
        case_hits = set(matcher.findall(blob.decode("utf-8", errors="replace").upper()))
        clocks = []
        try:
            walk(json.loads(blob), "", natives, case_hits, clocks)
        except (json.JSONDecodeError, UnicodeError, RecursionError) as error:
            unreadable.append({**record, "error": str(error), "raw_target_tokens": sorted(case_hits)})
            continue
        if case_hits:
            matched.append({"file": record, "case_keys": sorted(case_hits), "intake_fields_in_file": clocks})
    return {"captured_at": datetime.now(timezone.utc).isoformat(), "frozen_case_source": pin(SOURCE, source_bytes),
            "rg_argv": command, "lookup_source_keys": sorted(keys), "metadata_paths_listed": len(paths),
            "metadata_read_index": index, "files_with_case_hits": matched, "unparsed_or_unreadable": unreadable,
            "files_with_case_keys_and_intake_fields": [file for file in matched if file["intake_fields_in_file"]],
            "limits": "Current authorized metadata only. File-level co-occurrence requires a record-level custody join; "
                      "an unparsed artifact or no documented match gives no historical intake proof."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="write a separate observation without replacing the delivered scan")
    args = parser.parse_args()
    result = scan()
    output = HERE / ("intake_live.json" if args.live else "intake_lookup.json")
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS examined {result['metadata_paths_listed']} entries, {len(result['files_with_case_hits'])} case matches, "
          f"{len(result['files_with_case_keys_and_intake_fields'])} identity/clock file overlaps, "
          f"{len(result['unparsed_or_unreadable'])} metadata exceptions retained")
