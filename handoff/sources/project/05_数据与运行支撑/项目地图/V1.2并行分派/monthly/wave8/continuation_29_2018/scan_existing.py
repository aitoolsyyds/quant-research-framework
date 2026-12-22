"""Audit historical MONTH61 final and incomplete products using only controls and file names."""
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess
import sys
from zoneinfo import ZoneInfo

HERE=Path(__file__).resolve().parent
MONTHLY=HERE.parent.parent
sys.path.insert(0,str(MONTHLY/"wave5"))
from check_batch import HIST, INVENTORY, ROOT, checked, doc, need, pin, reconcile, save

FACTORS=HIST.parent
THIS="month61.29.2018"
PATTERN=re.compile(r"(?:^|/)(?:month61\.(\d\d)\.(20\d\d)|job_(\d\d)_(20\d\d))(?:/|$)")


def scan():
    inv=doc(INVENTORY)
    _,live=reconcile(THIS,inv)
    official=set(live["accepted_scopes"])
    allowed={f'month61.{r["bucket"]:02}.{r["year"]}':r for r in inv["rows"]}
    history=defaultdict(lambda:defaultdict(list))
    all_marks=Counter()
    for base in (FACTORS,MONTHLY):
        names=subprocess.check_output(["rg","--files","--hidden",str(base),"-g","RESULT_READY.json",
                                       "-g","SEGMENT_READY.json","-g","plan.json","-g","commit.json"],text=True)
        for name in names.splitlines():
            path=Path(name)
            all_marks[path.name]+=1
            if base==MONTHLY and path.is_relative_to(HERE.parent):
                continue
            matched=list(PATTERN.finditer(name))
            if not matched:
                continue
            match=matched[-1]
            bucket,year=(match.group(1),match.group(2)) if match.group(1) else (match.group(3),match.group(4))
            scope=f"month61.{bucket}.{year}"
            if scope in official:
                continue
            root=Path(name[:match.end()].rstrip("/"))
            history[(scope,root)][path.name].append(path)

    details=[]
    for (scope,root), marks in sorted(history.items()):
        row=allowed[scope]
        plans=[p for p in marks["plan.json"] if p.parent==root]
        commits=[p for p in marks["commit.json"] if p.parent.parent==root/"baseline"]
        markers=marks["RESULT_READY.json"]
        if not plans and not commits and not markers:
            continue
        scope_status="UNBOUND_OR_INCOMPLETE_MARKERS"
        frozen_parts={}
        have={}
        part_mismatches=[]
        if plans:
            p,=plans
            plan=doc(p)
            exact=plan.get("exact_scope",{})
            if (exact.get("keys"),exact.get("canonical_keys_sha256"))==(row["keys"],row["full_key_sha256"]):
                frozen_parts={f'{g}_{part["sequence"]:02d}':part for g,data in plan["phase_keys"].items()
                              for part in data["microbatches"]}
        for f in commits:
            c=doc(f)
            part=f.parent.name
            expect=frozen_parts.get(part)
            if expect is None or c.get("part")!=part or c.get("keys")!=expect["keys"]                     or c.get("key_sha256")!=expect["expected_canonical_key_sha256"]:
                part_mismatches.append(str(f))
            else:
                have[part]={"commit":pin(f),"keys":c["keys"]}
        if frozen_parts and have.keys()==frozen_parts.keys() and not part_mismatches:
            scope_status="ALL_COMMITTED_PART_METADATA_PRESENT"
        elif frozen_parts and not part_mismatches:
            scope_status="INCOMPLETE_CHECKPOINT_SET"
        covered_ready=[]
        for p in markers:
            d=doc(p)
            if (d.get("scope"),d.get("key_count"),d.get("effects"))==(scope,row["keys"],False):
                covered_ready.append(pin(p))
        if covered_ready:
            scope_status="UNPOSTED_COMPLETE_MARKER_REQUIRES_NATIVE_PROOF"
        if frozen_parts or covered_ready:
            details.append({
                "scope":scope,"historical_root":str(root),"state":scope_status,"full_expected_keys":row["keys"],
                "matched_structural_keys":sum(p["keys"] for p in have.values()),"matched_parts":have,
                "total_expected_parts":len(frozen_parts),"missing_parts":sorted(set(frozen_parts)-have.keys()),
                "mismatched_commit_controls":part_mismatches,"matching_complete_markers":covered_ready,
                "historical_partial_markers_count":len(marks["SEGMENT_READY.json"]),
                "plans":[pin(p) for p in plans],
            })
    ranked=[d for d in details if d["state"] in {"ALL_COMMITTED_PART_METADATA_PRESENT","UNPOSTED_COMPLETE_MARKER_REQUIRES_NATIVE_PROOF"}]
    return {
        "at":datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(),
        "scope_being_executed_excluded":THIS,"roots_scanned":[str(FACTORS),str(MONTHLY)],
        "formal_baseline":{"accepted_bucket_years":len(official),"unposted_bucket_years":len(allowed)-len(official),
                           "accepted_keys":live["axis"]["accepted_keys"],"formal_event_file":live["events"]},
        "control_file_counts":dict(all_marks),"status_counts":dict(Counter(r["state"] for r in details)),
        "read_only_adoption_candidates":ranked,"other_retained_partial_controls": [d for d in details if d not in ranked],
        "scan_boundary":"File names and JSON controls only. No binary production shards, quotes, or shared lock opened.",
    }


if __name__=="__main__":
    report=scan()
    path=HERE/"EXISTING_PRODUCTION_AUDIT.json"
    save(path,report)
    print(json.dumps({"report":pin(path),"counts":report["status_counts"],
                      "candidates":[r["scope"] for r in report["read_only_adoption_candidates"]]},ensure_ascii=False))
