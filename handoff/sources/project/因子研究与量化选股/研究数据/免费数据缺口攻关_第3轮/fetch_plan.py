"""Replay the recorded bounded request plan; existing successes/failures skipped."""
import argparse
import json
from acquire import ROOT, fetch

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", help="fetch one recorded label; omit to replay all")
    args = parser.parse_args()
    plan = json.loads((ROOT / "acquisition_plan.json").read_text())["requests"]
    if args.label and args.label not in {x["label"] for x in plan}:
        parser.error("label is absent from the bounded plan")
    for row in plan:
        if args.label and row["label"] != args.label:
            continue
        result = fetch(row["label"], row["url"], row["cap_bytes"], row["byte_range"])
        print(row["label"], result["status"], result.get("http_status"))
