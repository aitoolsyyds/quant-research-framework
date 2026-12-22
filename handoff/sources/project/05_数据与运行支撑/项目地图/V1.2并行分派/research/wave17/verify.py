"""Replay original Portal and CLI behavior against an isolated Wave 17 state."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from run_candidate import HERE, PORTAL, PROJECT


spec = importlib.util.spec_from_file_location("prior_checks", HERE.parent/"wave15/verify.py")
prior = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prior)
LEGACY = HERE.parent/"wave15/moderator_canonical"


def bindings(case_id, card_id, target_id):
    return ("receive-research", "--case-id", case_id, "--card-id", card_id, "--target-id", target_id)


class Wave17Checks(prior.Checks):
    def call(self, name, command, cwd=PROJECT):
        proc = subprocess.run(command, cwd=cwd, capture_output=True, text=True, timeout=35)
        result = {"name":name, "command":command, "exit":proc.returncode, "stderr":proc.stderr,
                  "output":json.loads(proc.stdout) if proc.stdout else None}
        self.commands.append(result)
        return result

    def cli(self, name, *arguments, state=None):
        result = self.feedback_command(name, state or self.state, *arguments)
        self.commands.append(result)
        return result

    def rejected(self, result, reason):
        self.check(result["exit"] == 2 and result["output"] == {"status":"REJECTED", "reason":reason},
                   result["name"]+" refused with "+reason)

    def verify(self):
        case = prior.read(HERE/"amtx_managed_case.json")
        mara = prior.read(LEGACY/"receipt.json")
        original = case["originating_02_research_target"]
        card = case["card"]
        receive = bindings(case["case_id"], card["card_id"], original["target_id"])
        source_refs = case["bound_artifacts"] + [case["license"], original["target_file"], original["score_receipts"],
                                                 case["archival_evidence"][0]["data"]]
        for row in source_refs:
            self.check(prior.sha(PROJECT/row["path"]) == row["sha256"], "fixed input "+Path(row["path"]).name)
        monitored = [LEGACY/"state"/name for name in prior.DB_NAMES]
        monitored += [LEGACY/"receipt.json", HERE/"amtx_managed_case.json",
                      HERE.parent/"wave14/mara_case.json"]
        monitored += [PROJECT/row["path"] for row in source_refs]
        monitored += [PORTAL/"serve.py", *[PORTAL/"domains/historical_performance"/name
                                          for name in ("research_registration.py", "feedback.py", "admitted_routes.py")]]
        before = {path:prior.sha(path) for path in monitored}
        self.state.mkdir()
        for name in prior.DB_NAMES:
            shutil.copyfile(LEGACY/"state"/name, self.state/name)
        baseline = self.rows(self.state)
        baseline_annotations = [r for r in baseline if r[0] == "01_research_annotation"]
        self.check(len(baseline) == 7 and len(baseline_annotations) == 1
                   and json.loads(baseline_annotations[0][3]) == mara,
                   "source snapshot contains six 04 records and the actual managed MARA receipt")
        original_legacy = prior.read(prior.PROOF)
        with self.server("native_baseline", [PORTAL/"serve.py"], self.state):
            baseline_http = self.old_http(original_legacy)
            self.check(self.request(prior.ANNOTATION_API, as_of=mara["received_at"])["items"] == [mara],
                       "unmodified Portal uses actual MARA receipt")

        self.rejected(self.call("native_amtx_before_patch", [sys.executable, "-B", "-m",
                      "domains.historical_performance.feedback", "--state-dir", str(self.state), *receive], cwd=PORTAL),
                      "RESEARCH_CASE_UNKNOWN")
        self.rejected(self.cli("amtx_using_mara_card",
                               *bindings(case["case_id"], mara["card_id"], original["target_id"])),
                      "RESEARCH_CARD_BINDING_MISMATCH")
        self.rejected(self.cli("amtx_using_mara_target",
                               *bindings(case["case_id"], card["card_id"], mara["original_02_target_id"])),
                      "RESEARCH_TARGET_BINDING_MISMATCH")
        self.rejected(self.cli("mara_using_amtx_card",
                               *bindings(mara["case_id"], card["card_id"], mara["original_02_target_id"])),
                      "RESEARCH_CARD_BINDING_MISMATCH")
        self.rejected(self.cli("unlisted_case", *bindings("unreviewed-amtx", card["card_id"], original["target_id"])),
                      "RESEARCH_CASE_UNKNOWN")

        wrong_case = self.run/"modified_bundle.json"
        wrong_case.write_bytes((HERE/"amtx_managed_case.json").read_bytes()+b"\n")
        code = """
from pathlib import Path
import sys
sys.path.insert(0, sys.argv.pop(1))
from run_candidate import load_candidate
candidate = load_candidate()
path = Path(sys.argv.pop(1)).relative_to(candidate.admitted.PROJECT)
_, sealed_sha, body_sha = candidate.CASE_BINDINGS[candidate.AMTX_CASE_ID]
candidate.CASE_BINDINGS[candidate.AMTX_CASE_ID] = (str(path), sealed_sha, body_sha)
from domains.historical_performance.feedback import main
main()
"""
        self.rejected(self.call("edited_bundle_original_seal", [sys.executable, "-B", "-c", code, str(HERE),
                      str(wrong_case), "--state-dir", str(self.state), *receive]),
                      "RESEARCH_ARTIFACT_HASH_MISMATCH")
        self.check(self.rows(self.state) == baseline, "all refusals leave original SQLite rows intact")

        candidate = [HERE/"run_candidate.py", "serve"]
        with self.server("candidate_online", candidate, self.state):
            self.check(self.request(prior.ANNOTATION_API)["items"] == [mara],
                       "candidate startup and GET do not create AMTX")
            started = datetime.now(timezone.utc)
            with ThreadPoolExecutor(max_workers=2) as pool:
                jobs = [pool.submit(self.feedback_command, f"concurrent_amtx_{i}", self.state, *receive)
                        for i in (1, 2)]
                runs = [job.result() for job in jobs]
            self.commands.extend(runs)
            receipt = runs[0]["output"]
            self.check(all(row["exit"] == 0 and row["output"] == receipt for row in runs),
                       "concurrent native commands return one identical AMTX receipt")
            at = receipt["received_at"]
            actual = datetime.fromisoformat(at)
            before_first = prior.z(actual - timedelta(microseconds=1))
            self.check(started <= actual <= datetime.now(timezone.utc)
                       and datetime.fromisoformat(receipt["source_archived_at"]) < actual
                       and receipt["historical_project_ingestion_at"] is None,
                       "real first receive follows the original archive; 2021 project intake stays unknown")
            self.check(receipt["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and receipt["symbol"] == "AMTX"
                       and receipt["score_security_id"] == "SHARADAR:198722"
                       and receipt["security_id"] == "SEC-CIK:0000738214:COMMON"
                       and receipt["decision_at"] == original["original_decision_at"]
                       and receipt["original_02_target_id"] == original["target_id"]
                       and receipt["original_02_rank"] == 6,
                       "AMTX accepted for same licensed security, exact original cutoff, and unchanged 02 target")
            facts = receipt["public_evidence_status"]
            self.check(facts["issuer_preliminary_announcement"] and facts["official_reconstitution_schedule"]
                       and facts["final_issuer_index_membership_at_cutoff"] is facts["passive_share_demand_at_cutoff"] is None
                       and len(facts["excluded_at_decision"]) == 2 and not facts["issuer_full_text_archived_locally"],
                       "public evidence records preliminary selection and schedule, two exclusions, and unresolved final membership and flow")
            self.check(receipt["analysis_eligibility"]["status"] == "NO_ANALYSIS_TARGET"
                       and receipt["analysis_eligibility"]["reasons"] == mara["analysis_eligibility"]["reasons"]+case["case_analysis_blockers"]
                       and receipt["analysis_target"] is receipt["order_target"] is None
                       and receipt["order_authorization"] is False
                       and all(receipt[field] == "none" for field in ("decision_effect","score_effect","target_effect","training_use")),
                       "AMTX opens no analysis, execution, scoring or training path")
            rid = receipt["receipt_id"]
            for cutoff in (before_first, card["decision_at"]):
                response = self.request(prior.ANNOTATION_API, 404, receipt_id=rid, as_of=cutoff)
                self.check(response == {"error":"RESEARCH_RECEIPT_NOT_VISIBLE"}, "specific receipt unavailable at "+cutoff)
            self.check(self.request(prior.ANNOTATION_API, as_of=card["decision_at"])["items"] == [],
                       "historical cutoff shows neither later-received archive")
            self.check(self.request(prior.ANNOTATION_API, as_of=before_first)["items"] == [mara],
                       "one microsecond before AMTX shows original MARA only")
            exact = self.request(prior.ANNOTATION_API, as_of=at)["items"]
            self.check({r["symbol"]:r for r in exact} == {"AMTX":receipt, "MARA":mara},
                       "at the exact first receipt both cases are visible")
            self.check(self.request(prior.ANNOTATION_API, 405, method="POST") == {"error":"READ_ONLY"},
                       "unchanged HTTP surface remains read-only")
            earlier_page = self.request(prior.PAGE, decision_at=before_first)
            later_page = self.request(prior.PAGE, decision_at=at)
            self.check("MARA" in earlier_page and "AMTX" not in earlier_page and "MARA" in later_page and "AMTX" in later_page
                       and later_page.count("研究已接收，分析目标未生成") == 2, "native page reflects dual cutoff and research-only labels")
            self.save("page_before.html", earlier_page)
            self.save("page_at.html", later_page)
            self.check(self.old_http(original_legacy) == baseline_http, "all original 04 and opportunity HTTP readbacks match")
            after = self.rows(self.state)
            self.check(len(after) == len(baseline)+1 and [row for row in after if row[1] != rid] == baseline,
                       "one AMTX row added with prior MARA and six 04 rows identical byte-for-byte")

        stored = prior.sha(self.state/prior.RECEIPTS)
        repeat = self.cli("repeat_amtx", *receive)
        repeat_mara = self.cli("repeat_mara", *bindings(mara["case_id"], mara["card_id"], mara["original_02_target_id"]))
        visible = self.cli("cli_read_exact", "read-research", "--receipt-id", rid, "--as-of", at)
        self.rejected(self.cli("cli_read_before", "read-research", "--receipt-id", rid, "--as-of", before_first),
                      "RESEARCH_RECEIPT_NOT_VISIBLE")
        self.check(repeat["exit"] == repeat_mara["exit"] == visible["exit"] == 0
                   and repeat["output"] == visible["output"] == receipt and repeat_mara["output"] == mara,
                   "both duplicate receipts retain original bodies and first timestamps after CLI reopen")
        with self.server("candidate_reopened", candidate, self.state):
            self.check(self.request(prior.ANNOTATION_API, receipt_id=rid, as_of=at)["items"] == [receipt]
                       and prior.sha(self.state/prior.RECEIPTS) == stored,
                       "new HTTP process reopens the same SQLite data with zero database mutations")

        counterfeit = self.run/"tampered"
        shutil.copytree(self.state, counterfeit)
        fake_facts = {**facts, "final_issuer_index_membership_at_cutoff":True}
        fake = json.dumps({**receipt, "public_evidence_status":fake_facts}, sort_keys=True, separators=(",", ":"))
        with closing(sqlite3.connect(counterfeit/prior.RECEIPTS)) as db, db:
            db.execute("UPDATE portal_records SET body=?,digest=? WHERE id=?", (fake, sha256(fake.encode()).hexdigest(), rid))
        self.rejected(self.cli("counterfeit_amtx_business_fact", "read-research", "--receipt-id", rid, "--as-of", at,
                               state=counterfeit), "RESEARCH_RECEIPT_BINDING_INVALID")
        with self.server("candidate_counterfeit", candidate, counterfeit):
            self.check(self.request(prior.ANNOTATION_API, 409, receipt_id=rid, as_of=at)
                       == {"error":"RESEARCH_RECEIPT_INTEGRITY_INVALID"},
                       "native read rejects claimed final membership even if attacker recomputes SQLite row digest")
            self.check(self.request(prior.ANNOTATION_API, receipt_id=mara["receipt_id"], as_of=at)["items"] == [mara],
                       "MARA specific read survives unrelated AMTX corruption in attack copy")
        self.check(all(prior.sha(path) == digest for path, digest in before.items()),
                   "canonical runtime and all read-only input hashes are unchanged")
        self.check(all(prior.sha(self.state/name) == before[LEGACY/"state"/name]
                       for name in prior.DB_NAMES if name != prior.RECEIPTS), "other state files remain byte-identical")
        self.save("receipt.json", receipt)
        return {"status":"PASS", "receipt":receipt, "original_mara_receipt":mara, "checks_passed":len(self.checks),
                "checks":self.checks, "commands":self.commands, "http_requests":self.requests,
                "feedback_rows":6, "annotation_rows":2, "database_sha256":stored,
                "protected_input_sha256":{str(path.relative_to(PROJECT)):digest for path,digest in before.items()},
                "verification_surface":"native CLI, native HTTP and persisted SQLite; no visual browser review"}


def main():
    label, = sys.argv[1:]
    if label in ("", ".", "..") or Path(label).name != label:
        raise SystemExit("Choose a new single-component wave17 subdirectory")
    run = HERE/label
    run.mkdir()
    checks = Wave17Checks(run)
    try:
        result = checks.verify()
    except Exception as error:
        checks.save("verification.json", {"status":"ISSUES", "error":repr(error), "checks":checks.checks,
                                          "commands":checks.commands, "http_requests":checks.requests})
        raise
    checks.save("verification.json", result)
    print(result["status"], "checks", result["checks_passed"], "HTTP", len(result["http_requests"]))


if __name__ == "__main__":
    main()
