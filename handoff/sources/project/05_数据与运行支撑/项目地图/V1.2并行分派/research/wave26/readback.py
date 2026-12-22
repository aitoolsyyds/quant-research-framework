"""Read both Wave 26 replays and the original 01 and 02 persisted scope."""
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]


def read(path):
    return json.loads(path.read_bytes())


def statuses(run):
    return [(r["label"], r["exit_code"], r["body"].get("reason")) for r in run["original_native_result"]["commands"]]


if __name__ == "__main__":
    left, right = (HERE/leaf for leaf in sys.argv[1:])
    a, b = [read(path/"audit.json") for path in (left,right)]
    assert a["source_facts"] == b["source_facts"] and a["market"] == b["market"]
    assert a["input_sha256"] == b["input_sha256"] and statuses(a) == statuses(b)
    old = [read(path/"original_persistent_receipt.json") for path in (left,right)]
    assert old[0] == old[1]
    receipts = []
    for path in (left,right):
        receipt = read(path/"isolated_native_receipt.json")
        db_path = path/"fresh/feedback_receipts.sqlite3"
        with sqlite3.connect(db_path.as_uri()+"?mode=ro&immutable=1",uri=True) as db:
            assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)
            stored, = db.execute("SELECT body FROM portal_records WHERE kind='01_research_annotation'").fetchall()
            assert json.loads(stored[0]) == receipt
        assert receipt["analysis_target"] is receipt["order_target"] is receipt["historical_project_ingestion_at"] is None
        receipts.append(receipt)
    assert receipts[0]["received_at"] != receipts[1]["received_at"]
    assert {r["receipt_id"] for r in receipts} == {old[0]["receipt_id"]}
    assert all({k:v for k,v in r.items() if k!="received_at"} ==
               {k:v for k,v in old[0].items() if k!="received_at"} for r in receipts)
    body = subprocess.run(["pdftotext","-f","1","-l","1","-raw",
                           str(HERE/"public/ftse_final_web_archive.pdf"),"-"],
                          capture_output=True,text=True,check=True,timeout=15).stdout.splitlines()
    entries = [line.strip() for line in body if "AEMETIS AMTX" in line]
    assert len(entries) == 1 and "June 28, 2021" in "\n".join(body)
    native_01 = read(PROJECT/"01_投资目标与研究/V1.2判断卡制作/local_receipt.json")
    assert native_01["initial_card"]["card"]["purpose"] == "synthetic_only"
    print(json.dumps({"matching_business_outputs":True,"same_native_status_checks":len(statuses(a)),
                      "native_db_fresh_reopens":2,"archived_receipt_id":old[0]["receipt_id"],
                      "archived_actual_received_at":old[0]["received_at"],
                      "fresh_received_at":[r["received_at"] for r in receipts],
                      "final_pdf_first_page_row":"AEMETIS AMTX",
                      "checked_original_01_control_scope":native_01["scope"],
                      "historical_project_ingestion_at":None},
                     ensure_ascii=False,indent=2))
