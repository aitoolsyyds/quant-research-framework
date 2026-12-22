"""Verify a managed-state upgrade with the real Portal service and legacy receipts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import select
import shutil
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode

from run_candidate import HERE, PROJECT, PORTAL


MAP = HERE.parents[2]
CONTROL = MAP / "V1.2中控联调/portal_canonical_acceptance/feedback_canonical_readback"
LEGACY = CONTROL / "state"
PROOF = CONTROL / "verification.json"
ANNOTATION_API = "/api/admitted-research-history/research-annotations"
PAGE = "/apps/web/admitted-research-history"
OLD_API = "/api/admitted-research-history/"
RECEIPTS = "feedback_receipts.sqlite3"
CASE_ID = "mara-mom12m-202105"
DB_NAMES = ("policies.sqlite3", "opportunities.sqlite3", "admitted_history.sqlite3", RECEIPTS)


def read(p):
    return json.loads(p.read_bytes())


def sha(p):
    return sha256(p.read_bytes()).hexdigest()


def z(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


class Checks:
    def __init__(self, run):
        self.run = run
        self.state = run / "state"
        self.commands = []
        self.requests = []
        self.checks = []

    def check(self, ok, name):
        if not ok:
            raise ValueError(name)
        self.checks.append(name)

    def save(self, name, data):
        (self.run / name).write_text(data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, indent=2)+"\n")

    @contextmanager
    def server(self, name, source, state):
        command = [sys.executable, "-B", *map(str, source), "--port", "0", "--state-dir", str(state)]
        log = self.run / (name+".stderr")
        with log.open("wb") as err, subprocess.Popen(command, cwd=PROJECT, stdout=subprocess.PIPE, stderr=err) as proc:
            try:
                ready, _, _ = select.select([proc.stdout], [], [], 20)
                banner = proc.stdout.readline().decode().strip() if ready else ""
                match = re.fullmatch(r"Investment OS: http://127\.0\.0\.1:(\d+)/apps/web/", banner)
                self.check(match is not None, f"{name} started native Portal over loopback")
                self.port = int(match[1])
                yield
            finally:
                if proc.poll() is None:
                    proc.terminate()
                self.commands.append({"name": name, "command": command, "exit": proc.wait(timeout=10), "stderr": log.name})

    def request(self, path, status=200, *, method="GET", headers=None, **query):
        route = path + ("?" + urlencode(query) if query else "")
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=15)) as client:
            client.request(method, route, headers=headers or {})
            response = client.getresponse()
            data = response.read()
            self.requests.append({"method": method, "path": route, "status": response.status, "sha256": sha256(data).hexdigest()})
            self.check(response.status == status, f"{method} {route} returned {status}")
            if method != "HEAD" and response.getheader("Content-Type", "").startswith("application/json"):
                return json.loads(data)
            return data.decode()

    def feedback_command(self, name, state, *args):
        command = [sys.executable, "-B", str(HERE/"run_candidate.py"), "feedback", "--state-dir", str(state), *args]
        proc = subprocess.run(command, cwd=PROJECT, capture_output=True, text=True, timeout=35)
        return {"name": name, "command": command, "exit": proc.returncode, "stderr": proc.stderr,
                "output": json.loads(proc.stdout) if proc.stdout else None}

    def rows(self, state):
        with closing(sqlite3.connect((state/RECEIPTS).as_uri()+"?mode=ro", uri=True)) as db:
            self.check(db.execute("PRAGMA integrity_check").fetchone() == ("ok",), "receipt SQLite integrity")
            return db.execute("SELECT * FROM portal_records ORDER BY kind,id").fetchall()

    def old_http(self, proof):
        rows = {}
        for label, sample in proof["reports"].items():
            cutoff = max(r["received_at"] for r in proof["receipts"] if r["receipt_id"] in sample["receipt_ids"])
            rows[label] = self.request(OLD_API+sample["source_run_id"], decision_at=cutoff)
            self.check(rows[label]["report"]["closing_nav"] == sample["closing_nav"]
                       and {r["receipt_id"] for r in rows[label]["receipts"]} == set(sample["receipt_ids"]),
                       f"{label} native report and both old feedback receipts remain available")
        for scope in ("historical", "synthetic"):
            rows[scope] = self.request("/api/opportunities", scope=scope, known_as_of=z(datetime.fromisoformat(proof["at"])))["items"]
            self.check(rows[scope], f"native {scope} opportunity list is readable")
        return rows

    def verify(self):
        candidate = [HERE / "run_candidate.py", "serve"]
        proof = read(PROOF)
        case = read(HERE.parent / "wave14/mara_case.json")
        original = PROJECT / case["originating_02_research_target"]["target_file"]["path"]
        original_hash = sha(original)
        source_hashes = {name: sha(LEGACY / name) for name in DB_NAMES}
        self.state.mkdir()
        for name in DB_NAMES:
            shutil.copyfile(LEGACY/name, self.state/name)
        legacy_rows = self.rows(self.state)
        self.check(sum(row[0]=="feedback_receipt" for row in legacy_rows)==6
                   and not any(row[0]=="01_research_annotation" for row in legacy_rows),
                   "authentic legacy snapshot has six old feedback receipts and zero annotation rows")
        with self.server("canonical_before", [PORTAL/"serve.py"], self.state):
            baseline = self.old_http(proof)
            old_page = self.request(PAGE)
            self.check("02 研究接收" not in old_page, "original Portal has no new annotation section")

        case_id = case["card"]["card_id"]
        target_id = case["originating_02_research_target"]["target_id"]
        args = ["receive-research", "--case-id", CASE_ID, "--card-id", case_id, "--target-id", target_id]
        with self.server("candidate_online", candidate, self.state):
            self.check(self.old_http(proof) == baseline, "all original HTTP records agree before registration")
            self.check(self.request(ANNOTATION_API)["items"] == [] and "02 研究接收" not in self.request(PAGE),
                       "Portal startup and GET do not register an annotation")
            for key, reason in (("--card-id", "RESEARCH_CARD_BINDING_MISMATCH"),
                                ("--target-id", "RESEARCH_TARGET_BINDING_MISMATCH"),
                                ("--case-id", "RESEARCH_CASE_UNKNOWN")):
                falsified = args.copy()
                falsified[falsified.index(key)+1] = "0"*64
                bad = self.feedback_command("wrong_"+key[2:], self.state, *falsified)
                self.commands.append(bad)
                self.check(bad["exit"] == 2 and bad["output"]["reason"] == reason, f"registration refuses forged {key}")
            self.check(self.rows(self.state) == legacy_rows, "rejected claims create no receipt")

            started = datetime.now(timezone.utc)
            with ThreadPoolExecutor(max_workers=2) as pool:
                written = list(pool.map(lambda index: self.feedback_command(f"register_{index}", self.state, *args), (1,2)))
            self.commands.extend(written)
            receipt = written[0]["output"]
            self.check(all(row["exit"] == 0 and row["output"] == receipt for row in written),
                       "two separate concurrent native registration commands return the same result")
            received = datetime.fromisoformat(receipt["received_at"])
            self.check(started <= received <= datetime.now(timezone.utc)
                       and datetime.fromisoformat(receipt["source_archived_at"]) < received
                       and receipt["historical_project_ingestion_at"] is None, "actual first receive clock remains separate from older history")
            rid = receipt["receipt_id"]
            self.check(receipt["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and receipt["symbol"] == "MARA"
                       and receipt["original_02_rank"] == 1 and receipt["original_02_target_id"] == target_id
                       and receipt["analysis_eligibility"]["status"] == "NO_ANALYSIS_TARGET"
                       and len(receipt["analysis_eligibility"]["reasons"]) == 6
                       and receipt["analysis_target"] is None and receipt["order_target"] is None
                       and receipt["order_authorization"] is False, "managed receipt preserves the actual research binding and blocked analysis")
            before = z(received - timedelta(microseconds=1))
            for as_of in (before, receipt["decision_at"]):
                result = self.request(ANNOTATION_API, 404, receipt_id=rid, as_of=as_of)
                self.check(result["error"] == "RESEARCH_RECEIPT_NOT_VISIBLE", "history cutoff represents actual nonvisibility")
            at = receipt["received_at"]
            self.check(self.request(ANNOTATION_API, receipt_id=rid, as_of=at)["items"] == [receipt],
                       "receipt visible at its exact first wall-clock recording time")
            self.request(ANNOTATION_API, 400, as_of="2021-05-28T20:00:01", receipt_id=rid)
            self.request(ANNOTATION_API, 400, receipt_id="../../else")
            self.request(ANNOTATION_API, 400, headers={"Host":"external.invalid"})
            self.request(ANNOTATION_API, 200, method="HEAD", receipt_id=rid, as_of=at)
            self.check(self.request(ANNOTATION_API, 405, method="POST")["error"] == "READ_ONLY",
                       "new HTTP route exposes only read methods")
            legacy_page = self.request(PAGE, decision_at=before)
            current_page = self.request(PAGE, decision_at=at)
            self.check("02 研究接收" not in legacy_page and "02 研究接收" in current_page
                       and "MARA" in current_page and receipt["original_02_batch_id"] in current_page
                       and "研究已接收，分析目标未生成" in current_page, "actual native page reflects the exact receipt cutoff")
            self.save("page_before.html", legacy_page)
            self.save("page_at.html", current_page)

            old_matches = self.old_http(proof)
            self.check(old_matches == baseline, "candidate and receipt leave the original report, 04 feedback, and opportunity output unchanged")
            after = self.rows(self.state)
            self.check(len(after) == len(legacy_rows)+1 and [r for r in after if r[0]!="01_research_annotation"] == legacy_rows,
                       "one additional annotation, all old SQLite rows byte-identical")

        stored = sha(self.state / RECEIPTS)
        repeated = self.feedback_command("repeat", self.state, *args)
        readback = self.feedback_command("read_managed_exact", self.state, "read-research", "--receipt-id", rid, "--as-of", at)
        prior_cli = self.feedback_command("read_managed_prior", self.state, "read-research", "--receipt-id", rid, "--as-of", before)
        legacy_cli = self.feedback_command("read_managed_legacy", self.state, "read",
                                           "--receipt-id", proof["reports"]["Mom12m"]["receipt_ids"][1])
        self.commands.extend((repeated, readback, prior_cli, legacy_cli))
        self.check(repeated["exit"] == readback["exit"] == legacy_cli["exit"] == 0
                   and repeated["output"] == readback["output"] == receipt
                   and prior_cli["exit"] == 2 and prior_cli["output"]["reason"] == "RESEARCH_RECEIPT_NOT_VISIBLE"
                   and legacy_cli["output"]["schema"] == "v12-historical-feedback-receipt/1",
                   "native managed read and stable repeat work alongside untouched old CLI read")
        with self.server("candidate_reopen", candidate, self.state):
            self.check(self.request(ANNOTATION_API, receipt_id=rid, as_of=at)["items"] == [receipt]
                       and sha(self.state / RECEIPTS) == stored, "real restart rereads exact receipt with zero mutation")

        tamper = self.run / "tampered"
        tamper.mkdir()
        for name in DB_NAMES:
            shutil.copyfile(self.state/name, tamper/name)
        counterfeit = {**receipt, "score_security_id": "SHARADAR:1",
                       "decision_at": "2021-05-28T20:00:00Z"}
        counterfeit_body = json.dumps(counterfeit, sort_keys=True, separators=(",", ":"))
        with closing(sqlite3.connect(tamper/RECEIPTS)) as sql, sql:
            sql.execute("UPDATE portal_records SET body=?,digest=? WHERE id=?",
                        (counterfeit_body, sha256(counterfeit_body.encode()).hexdigest(), rid))
        with self.server("counterfeit", candidate, tamper):
            self.check(self.request(ANNOTATION_API, 409, receipt_id=rid, as_of=at)["error"]
                       == "RESEARCH_RECEIPT_INTEGRITY_INVALID", "semantic binding seal catches a forged row even with a recomputed DB digest")
            bad_page = self.request(PAGE, decision_at=at)
            self.check("研究接收记录暂不可用" in bad_page and "769.62 USD" in bad_page,
                       "isolated receipt corruption leaves legacy report list readable")

        p2 = MAP / "V1.2_P2固定样例联验/one_command_run_001"
        control = read(p2 / "02_target.json")
        command = [
            sys.executable, "-B", str(PROJECT/"02_因子研究与量化选股/V1.2选股制作/build_p1_target.py"),
            "--card", str(p2/"01_value.json"), "--manifest-sha256", control["target"]["manifest_sha256"],
        ]
        original_p2 = subprocess.run(command, cwd=PROJECT, capture_output=True, text=True, timeout=30)
        self.commands.append({"name": "original_p2_synthetic", "command": command, "exit": original_p2.returncode,
                              "stderr": original_p2.stderr})
        self.check(original_p2.returncode == 0 and json.loads(original_p2.stdout) == control
                   and control["target"]["scope"] == "synthetic_only", "actual original synthetic 01→02 executable control unchanged")

        self.check(source_hashes == {name: sha(LEGACY/name) for name in DB_NAMES}
                   and sha(original) == original_hash, "read-only inputs, legacy sources and frozen score output unchanged")
        self.save("receipt.json", receipt)
        return {"status": "PASS_MANAGED_RESEARCH_INTAKE_CANDIDATE", "receipt": receipt, "checks_passed": len(self.checks),
                "checks": self.checks, "commands": self.commands, "http_requests": self.requests,
                "old_feedback_rows": 6, "new_annotation_rows": 1, "database_sha256": stored,
                "original_source_state_sha256": source_hashes, "browser_visual_validation": False,
                "restricted_runtime": "Candidate HTTP and read commands forbid pandas/pyarrow and source-material access; explicit registration may read only its sealed local references, no raw market archive."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    label = parser.parse_args().run
    if label in ("", ".", "..") or Path(label).name != label:
        parser.error("Choose one unused wave15 subdirectory name")
    run = HERE/label
    run.mkdir()
    checks = Checks(run)
    try:
        result = checks.verify()
    except Exception as error:
        checks.save("verification.json", {"status":"ISSUES", "error":str(error),
                                          "checks":checks.checks, "commands":checks.commands,
                                          "http_requests":checks.requests})
        raise
    checks.save("verification.json", result)
    print(result["status"], result["checks_passed"], len(result["http_requests"]))


if __name__ == "__main__":
    main()
