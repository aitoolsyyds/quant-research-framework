"""Run the unchanged managed CLI on an isolated database copy and review the new short-term case."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from case import CASE, HERE, PROJECT, TARGET, load, ref, replay


PORTAL = PROJECT/"05_数据与运行支撑/Investment_OS_2.0"
BASE = HERE.parent/"wave15/moderator_canonical"
CANONICAL_MODULES = ("feedback.py","research_registration.py","admitted_routes.py")
DB = "feedback_receipts.sqlite3"


def rows(path):
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)) as con:
        assert con.execute("PRAGMA integrity_check").fetchone()==("ok",)
        return con.execute("SELECT * FROM portal_records ORDER BY kind,id").fetchall()


def verify(run):
    checked = []
    calls = []

    def check(ok, label):
        if not ok:
            raise ValueError(label)
        checked.append(label)

    def call(name, *args):
        command = [sys.executable,"-B","-m","domains.historical_performance.feedback","--state-dir",str(state),*args]
        p = subprocess.run(command,cwd=PORTAL,text=True,capture_output=True,timeout=20)
        record = {"name":name,"command":command,"exit_code":p.returncode,
                  "stdout":json.loads(p.stdout) if p.stdout else None,"stderr":p.stderr}
        calls.append(record)
        return record

    candidate = load(CASE)
    original = load(TARGET)
    control = load(BASE/"receipt.json")
    source = BASE/"state"/DB
    module_paths = [PORTAL/"domains/historical_performance"/p for p in CANONICAL_MODULES]
    hashes = {str(p):ref(p)["sha256"] for p in [*module_paths,source,TARGET]}
    state = run/"state"
    state.mkdir()
    managed = state/DB
    shutil.copyfile(source,managed)
    before = rows(managed)
    before_sha = ref(managed)["sha256"]

    check(replay(candidate["research_material_archived_at"]) == candidate, "frozen case retained and independent readback agrees")
    check(candidate["card"]["path"] == "short_term" and candidate["same_security"]["provider_id"] == "SHARADAR:198722"
          and candidate["original_02"]["rank"] == 6 and candidate["original_02"]["target_id"] == original["target_id"]
          and candidate["original_02"]["decision_at"] == "2021-06-30T20:00:01Z",
          "short-term issuer evidence and frozen original 02 relate to the same class and decision")
    check(len(candidate["historically_visible"]) == 4 and "fund_holdings_available_later" in candidate["explicitly_excluded_at_cutoff"]
          and "issuer_later_q2_result" in candidate["explicitly_excluded_at_cutoff"],
          "post-cutoff filing and funds reports excluded even when their tables refer to June 30")
    check(candidate["historical_project_ingestion"] is None and candidate["target_status"] == "NO_ANALYSIS_TARGET"
          and candidate["analysis_target"] is candidate["order_target"] is None
          and candidate["local_licensed_use"]["production_quote_entitlement"] is None,
          "project intake, rights and execution terms remain unfilled")
    check(sum(r[0]=="feedback_receipt" for r in before)==6 and sum(r[0]=="01_research_annotation" for r in before)==1,
          "isolated authentic state starts with six historical receipts and the existing MARA control")

    previous = call("published_mara_read_control","read-research","--receipt-id",control["receipt_id"],
                    "--as-of",control["received_at"])
    check(previous["exit_code"] == 0 and previous["stdout"] == control,
          "unchanged canonical reader returns the preexisting approved MARA receipt")
    amtx_card = candidate["card"]["card_id"]
    amtx_target = candidate["original_02"]["target_id"]
    negative = call("actual_amtx_registration","receive-research","--case-id",candidate["case_id"],
                    "--card-id",amtx_card,"--target-id",amtx_target)
    check(negative["exit_code"] == 2 and negative["stdout"] == {"status":"REJECTED","reason":"RESEARCH_CASE_UNKNOWN"},
          "current canonical receive refuses the unregistered real short-term case")
    wrong_card = call("amtx_card_under_mara_id","receive-research","--case-id",control["case_id"],
                      "--card-id",amtx_card,"--target-id",amtx_target)
    check(wrong_card["exit_code"] == 2 and wrong_card["stdout"]["reason"] == "RESEARCH_CARD_BINDING_MISMATCH",
          "approved MARA case ID cannot authorize the AMTX card")
    wrong_target = call("amtx_target_under_mara_card","receive-research","--case-id",control["case_id"],
                        "--card-id",control["card_id"],"--target-id",amtx_target)
    check(wrong_target["exit_code"] == 2 and wrong_target["stdout"]["reason"] == "RESEARCH_TARGET_BINDING_MISMATCH",
          "approved MARA card ID cannot authorize a different original target")
    check(rows(managed) == before and ref(managed)["sha256"] == before_sha,
          "no candidate record written and original managed rows byte-identical")
    check({str(p):ref(p)["sha256"] for p in [*module_paths,source,TARGET]} == hashes,
          "canonical route, guarded registry, original target, and original database untouched")
    return {"status":"PASS_AMTX_SHORT_TERM_ATTACHMENT_WITH_CONTROLLED_CANONICAL_REFUSAL",
            "case_sha256":ref(CASE)["sha256"],"case_id":candidate["case_id"],
            "checks":checked,"checks_passed":len(checked),"native_cli":calls,
            "before_after_state_sha256":before_sha,"source_hashes":hashes,"new_rows":0,
            "registration_status":"REJECTED","analysis_target":None,"order_target":None}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    label=parser.parse_args().run
    if label in ("",".","..") or Path(label).name != label:
        parser.error("Choose an unused subdirectory in wave16")
    run=HERE/label
    run.mkdir()
    result=verify(run)
    (run/"verification.json").write_text(json.dumps(result,indent=2,ensure_ascii=False)+"\n")
    print(result["status"],result["checks_passed"],len(result["native_cli"]))


if __name__=="__main__":
    main()
