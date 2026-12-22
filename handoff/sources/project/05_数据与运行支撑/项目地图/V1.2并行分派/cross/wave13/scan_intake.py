"""Freeze a metadata observation or independently inspect later directory changes."""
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
BASE = HERE.parent / "wave12"
FROZEN = HERE / "intake_frozen_index.json"
DYNAMIC = HERE / "intake_live_delta.json"
CUSIPS = {"G45667105", "N97284108", "M84116108", "056752108"}
NATIVES = {"189117","189383","189711","190868"}
INTAKE_FIELDS = {"ingested_at","received_at","actual_ingested_at","actual_received_at","source_received_at",
                 "receipt_at","first_ingested_at","project_ingested_at","consumed_at"}
IDENTITY_FIELDS = {"native","native_id","permaticker","security_id","instrument_id","issuer_native_id"}


def read(path):
    return json.loads(path.read_text())


def pin(path):
    body = path.read_bytes()
    return {"path":str(path),"bytes":len(body),"sha256":sha256(body).hexdigest()}


def iso_today():
    return datetime.now(timezone.utc).isoformat()


def previous_wave():
    receipt = read(BASE / "RESULT.json")
    recorded, = [item for item in receipt["deliverables"] if Path(item["path"]).name=="cross_node_replay.json"]
    path = Path(recorded["path"])
    assert pin(path)==recorded
    report = read(path)
    return recorded, report["scoped_intake_search"]["metadata_read_index"]


def lookup_accessions():
    sources = read(HERE / "sec_manifest.json")
    keys = {url.split("/")[-2] for url in sources.values()} | {"000119312516534644","000089542116000768"}
    assert all(re.fullmatch(r"\d{18}",key) for key in keys)
    forms = {f"{x[:10]}-{x[10:12]}-{x[12:]}" for x in keys}
    return keys|forms


def scan():
    locations = [ROOT/"01_投资目标与研究", BOARD/"research"]
    command = ["rg","--files","--max-filesize","2M","-g","*.json","-g","!**/raw/**",
               "-g","!**/captured/**","-g","!**/captured_basis/**",*map(str,locations)]
    paths = sorted(Path(path) for path in subprocess.check_output(command,text=True).splitlines())
    targets = lookup_accessions()|CUSIPS|{f"SHARADAR:{x}" for x in NATIVES}
    matcher = re.compile(r"(?<![0-9A-Z])(?:"+"|".join(map(re.escape,sorted(targets)))+r")(?![0-9A-Z])")
    started = iso_today()
    index, results = [], []
    for path in paths:
        blob = path.read_bytes()
        record = {"path":str(path),"bytes":len(blob),"sha256":sha256(blob).hexdigest()}
        index.append(record)
        text = blob.decode("utf-8")
        matched = set(matcher.findall(text.upper()))
        clocks = []

        def read_tree(data, locator):
            if isinstance(data,list):
                for i,value in enumerate(data):
                    read_tree(value,f"{locator}/{i}")
            elif isinstance(data,dict):
                for key,item in data.items():
                    pointer = f"{locator}/{key}"
                    if key in IDENTITY_FIELDS and str(item) in NATIVES:
                        matched.add(f"SHARADAR:{item}")
                    if key in INTAKE_FIELDS and isinstance(item,str):
                        try:
                            at=datetime.fromisoformat(item)
                        except ValueError:
                            continue
                        clocks.append({"pointer":pointer,"field":key,"timestamp":item,
                                       "has_timezone":at.utcoffset() is not None})
                    else:
                        read_tree(item,pointer)
        read_tree(json.loads(text),"")
        if matched:
            results.append({"file":record,"matched_tokens":sorted(matched),"intake_time_fields_in_same_file":clocks,
                            "status":"REQUIRES_FIELD_AND_VERSION_JOIN" if clocks else "MATCH_WITHOUT_PROJECT_INTAKE_FIELD"})
    return {"search_started_at":started,"search_finished_at":iso_today(),"rg_argv":command,"file_index":index,
            "files_with_target_tokens":results,
            "files_with_identity_and_parsable_intake_fields":sum(bool(r["intake_time_fields_in_same_file"]) for r in results)}


def changes(old,new):
    a,b = ({x["path"]:x for x in group} for group in (old,new))
    return {"old_count":len(a),"new_count":len(b),"added":[b[x] for x in sorted(b.keys()-a.keys())],
            "removed":[a[x] for x in sorted(a.keys()-b.keys())],
            "changed":[{"old":a[x],"new":b[x]} for x in sorted(a.keys()&b.keys()) if a[x]!=b[x]]}


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--freeze",action="store_true")
    mode.add_argument("--delta",action="store_true")
    args=parser.parse_args()
    current = scan()
    prev_pin, prev_paths = previous_wave()
    if args.freeze:
        current["prior_wave_receipt"]=prev_pin
        current["scope_note"]="Frozen observation of permitted 01/05 handoff metadata. SEC accepted and later archive reads are not historical intake receipts."
        with FROZEN.open("x") as out:
            out.write(json.dumps(current,ensure_ascii=False,indent=2)+"\n")
        print(f"PASS frozen index {len(current['file_index'])} metadata files, "
              f"{current['files_with_identity_and_parsable_intake_fields']} files shared target identity and intake field")
    else:
        old = read(FROZEN)
        delta_old = changes(prev_paths,current["file_index"])
        delta_frozen = changes(old["file_index"],current["file_index"])
        payload={"source_wave12_report":prev_pin,"frozen_wave13":pin(FROZEN),"live_scan":current,
                 "versus_wave12":delta_old,"versus_frozen_wave13":delta_frozen}
        temp=DYNAMIC.with_suffix(".tmp")
        temp.write_text(json.dumps(payload,ensure_ascii=False,indent=2)+"\n")
        temp.replace(DYNAMIC)
        print(f"PASS independent live index {len(current['file_index'])} metadata files, "
              f"+{len(delta_old['added'])}/~{len(delta_old['changed'])}/-{len(delta_old['removed'])} versus wave12; "
              f"{current['files_with_identity_and_parsable_intake_fields']} identity/intake field co-occurrences")
