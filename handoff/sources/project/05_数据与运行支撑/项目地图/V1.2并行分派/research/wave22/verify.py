"""Exercise the native opportunity CLI and unchanged Portal on a new state copy."""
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

from run_candidate import HERE, PORTAL, PROJECT

LEGACY = HERE.parents[1]/"execution/wave20/moderator_merge/live_state"
KEY = "macys-short_term"
DB = "opportunities.sqlite3"
API = "/api/opportunities"
PAGE = "/apps/web/opportunities"
CUTOFF = "2024-12-11T11:56:00Z"
BEFORE = "2024-12-11T11:55:59.999999Z"


def previous(stamp):
    return (datetime.fromisoformat(stamp)-timedelta(microseconds=1)).isoformat().replace("+00:00","Z")


def sha(path):
    return sha256(path.read_bytes()).hexdigest()


def copy_store(source, target):
    target.mkdir()
    for name in source.glob("*.sqlite3"):
        shutil.copyfile(name,target/name.name)


def rows(state):
    with closing(sqlite3.connect((state/DB).as_uri()+"?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA integrity_check").fetchone() != ("ok",):
            raise ValueError("SQLite integrity check failed")
        return db.execute("SELECT * FROM opportunity_version ORDER BY card_id").fetchall()


class Verify:
    def __init__(self, directory):
        self.directory = directory
        self.state = directory/"state"
        self.checks = []
        self.commands = []
        self.requests = []

    def write(self, name, content):
        if isinstance(content, str):
            (self.directory/name).write_text(content)
        else:
            (self.directory/name).write_text(json.dumps(content, ensure_ascii=False, indent=2)+"\n")

    def check(self, ok, text):
        if not ok:
            raise ValueError(text)
        self.checks.append(text)

    def cmd(self, label, args):
        command = [sys.executable,"-B",*map(str,args)]
        run = subprocess.run(command, cwd=PROJECT, text=True, capture_output=True, timeout=30)
        return {"name":label,"command":command,"exit_code":run.returncode,"stderr":run.stderr,
                "response":json.loads(run.stdout) if run.stdout else None}

    def intake(self, label, state=None):
        return self.cmd(label, [HERE/"run_candidate.py","intake","--state-dir",state or self.state])

    @contextmanager
    def portal(self, name, state, *, original=False):
        launcher = [str(PORTAL/"serve.py")] if original else [str(HERE/"run_candidate.py"),"serve"]
        cmd = [sys.executable,"-B",*launcher,"--port","0","--state-dir",str(state)]
        with (self.directory/(name+".stderr")).open("wb") as err, subprocess.Popen(
            cmd,cwd=PROJECT, stdout=subprocess.PIPE, stderr=err,
        ) as proc:
            try:
                ready,_,_ = select.select([proc.stdout],[],[],20)
                line = proc.stdout.readline().decode().strip() if ready else ""
                match = re.fullmatch(r"Investment OS: http://127\.0\.0\.1:(\d+)/apps/web/",line)
                self.check(match is not None,"native Portal starts for "+name)
                self.port = int(match[1])
                yield
            finally:
                if proc.poll() is None:
                    proc.terminate()
                self.commands.append({"name":name,"command":cmd,"exit_code":proc.wait(timeout=10)})

    def http(self, path, status=200, method="GET", **query):
        url = path+("?" + urlencode(query) if query else "")
        with closing(HTTPConnection("127.0.0.1",self.port,timeout=10)) as client:
            client.request(method,url)
            response=client.getresponse()
            body=response.read()
            self.requests.append({"path":url,"method":method,"status":response.status,"sha256":sha256(body).hexdigest()})
            self.check(response.status == status,f"{method} {url} returned {status}")
            if response.headers.get("Content-Type","").startswith("application/json"):
                return json.loads(body)
            return body.decode()

    def opportunity(self, as_of, known_as_of):
        return self.http(API+"/"+KEY,as_of=as_of,known_as_of=known_as_of)["items"][0]

    def run(self):
        names = [*LEGACY.glob("*.sqlite3"),*(PORTAL/"domains/opportunities").glob("*.py"),PORTAL/"serve.py",
                 *[HERE.parent/"wave21/moderator_refusal"/f for f in (
                     "decision_evidence.json","extended_input.json","at_issuer.json","at_issuer_judgment.json")],
                 HERE.parent/"wave21/public_evidence.json"]
        hashes = {str(p.relative_to(PROJECT)):sha(p) for p in names}
        copy_store(LEGACY,self.state)
        original_rows = rows(self.state)
        with self.portal("canonical_before_intake",self.state,original=True):
            original_latest = self.http(API+"/"+KEY)["items"][0]
        with self.portal("candidate_online",self.state):
            self.check(self.http(API+"/"+KEY)["items"][0] == original_latest,
                       "candidate starts with the same latest case as the unmodified service")
            frozen_at = original_latest["portal_imported_at"]
            self.check("evidence_supplement" not in original_latest["card"] and len(original_latest["timeline"]) == 3,
                       "current native baseline has exactly three preexisting Macy's short-term versions")
            original_historical = self.opportunity(CUTOFF,frozen_at)
            original_preliminary = self.opportunity(BEFORE,frozen_at)
            prior_by_scope = {scope:self.http(API,scope=scope,known_as_of=frozen_at)["items"]
                              for scope in ("historical","synthetic")}
            history_html = self.http(PAGE+"/"+KEY,as_of=CUTOFF,known_as_of=frozen_at)
            self.check("公开转载" not in history_html and "证据不足" in history_html,
                       "native baseline historical page shows insufficient evidence without new material")
            self.http(API+"/"+KEY,404,as_of=CUTOFF,known_as_of=CUTOFF)
            self.check(rows(self.state) == original_rows, "normal service startup did not register the supplement")

            changed_source = self.directory/"tampered_source.json"
            source = HERE.parent/"wave21/public_evidence.json"
            changed_source.write_bytes(source.read_bytes()+b"\n")
            code = """
from pathlib import Path
import sys
sys.path.insert(0, sys.argv.pop(1))
from run_candidate import load_candidate
candidate = load_candidate()
candidate.CAPTURE = Path(sys.argv.pop(1))
candidate.main()
"""
            refusal = self.cmd("tampered_capture_source",[ "-c",code,HERE,changed_source,"--state-dir",self.state])
            self.commands.append(refusal)
            self.check(refusal["exit_code"] == 2 and refusal["response"]["reason"] == "SOURCE_FILE_HASH_MISMATCH"
                       and rows(self.state) == original_rows,"explicit intake rejected edited source without writes")

            start = datetime.now(timezone.utc)
            with ThreadPoolExecutor(max_workers=2) as pool:
                calls = list(pool.map(self.intake, ("concurrent_one","concurrent_two")))
            self.commands += calls
            self.check(all(call["exit_code"] == 0 for call in calls),"two simultaneous native intake calls exited 0")
            received = [call["response"] for call in calls]
            self.check(sorted(result["inserted"] for result in received) == [0,1]
                       and received[0]["record"] == received[1]["record"]
                       and received[0]["portal_imported_at"] == received[1]["portal_imported_at"],
                       "SQLite persisted exactly one revision with one actual first receipt")
            receipt = received[0]
            record = receipt["record"]
            card = record["card"]
            decision, imported = card["decision_at"], receipt["portal_imported_at"]
            new_id = card["card_id"]
            self.check(start <= datetime.fromisoformat(decision) <= datetime.fromisoformat(imported) <= datetime.now(timezone.utc)
                       and record["source_capture_at"] < decision and CUTOFF < record["source_capture_at"],
                       "public event, actual source archive, Portal decision and Portal receipt have separate clocks")
            self.check(record["change"]["supersedes"] == original_latest["card"]["card_id"]
                       and card["historical_evidence_as_of"].startswith(CUTOFF.rstrip("Z"))
                       and card["decision"] == "insufficient_evidence" and card["execution_eligible"] is False
                       and all(card[field] is None for field in (
                           "executable_quote_usd","buy_price_cap","case_buy_price_cap","valid_until","analysis_target","order_target")),
                       "receipt preserves original historical cutoff, insufficient evidence, and empty execution fields")

            self.check(self.opportunity(decision,previous(imported)) == original_latest,
                       "one microsecond before actual Portal reception shows old current card")
            self.check(self.opportunity(previous(decision),imported) == original_latest,
                       "historical evidence cutoff before new version still shows old current card")
            exact = self.opportunity(decision,imported)
            self.check(exact["card"]["card_id"] == new_id and exact["portal_imported_at"] == imported
                       and len(exact["timeline"]) == 4 and not exact["can_create_execution_target"],
                       "at both exact boundaries native API reads the new research-only revision")
            self.check(self.opportunity(CUTOFF,imported) == original_historical
                       and self.opportunity(BEFORE,imported) == original_preliminary,
                       "original 06:56 version and predecessor stay byte-equivalent in response")
            for scope in ("historical","synthetic"):
                self.check(self.http(API,scope=scope,known_as_of=frozen_at)["items"] == prior_by_scope[scope],
                           scope+" previous full readback matches")
            pre_html = self.http(PAGE+"/"+KEY,as_of=decision,known_as_of=previous(imported))
            post_html = self.http(PAGE+"/"+KEY,as_of=decision,known_as_of=imported)
            self.check("公告前的公开转载" not in pre_html and all(x in post_html for x in (
                       "公告前的公开转载","0.03 美元","0.07 美元","0.05 美元","0.04 美元","06:58:21",
                       "原始版本未证","证据不足","本版未设买入条件")),
                       "native HTML shows differing estimate scopes and later SEC clock only on the new version")
            self.write("native_old.html",pre_html)
            self.write("native_new.html",post_html)
            self.write("native_historical.html",history_html)
            self.write("native_new.json",exact)
            self.write("receipt.json",receipt)
            after_rows = rows(self.state)
            self.check(len(after_rows)==len(original_rows)+1 and [row for row in after_rows if row[0]!=new_id]==original_rows,
                       "all prior SQLite rows preserved byte-for-byte")

        stored_hash = sha(self.state/DB)
        stable = self.intake("duplicate_after_restart")
        self.commands.append(stable)
        self.check(stable["exit_code"] == 0 and stable["response"] == {**receipt,"inserted":0}
                   and sha(self.state/DB) == stored_hash, "repeat is a byte-preserving read of the original receipt")
        with self.portal("native_reopened",self.state):
            self.check(self.opportunity(decision,imported) == exact and sha(self.state/DB) == stored_hash,
                       "new native service process reads persisted supplement without mutation")
            self.check(self.http(API+"/"+KEY,405,method="POST")["error"] == "READ_ONLY","public HTTP route stays read-only")
        for scenario in ("plain_edit","recomputed_fingerprint","recomputed_fingerprint_and_card_id"):
            attack = self.directory/scenario
            copy_store(self.state,attack)
            with self.portal("native_integrity_"+scenario,attack):
                with closing(sqlite3.connect(attack/DB)) as db, db:
                    body, saved_digest = db.execute(
                        "SELECT body,model_fingerprint FROM opportunity_version WHERE card_id=?", (new_id,)
                    ).fetchone()
                    forged = json.loads(body)
                    forged["card"]["evidence_supplement"]["repost"]["vendor_vintage_verified"] = True
                    if scenario != "recomputed_fingerprint":
                        forged["card"]["counter_evidence"].append("伪造公告前供应商原始版")
                    forged_id = new_id
                    if scenario == "recomputed_fingerprint_and_card_id":
                        card_body = {key:value for key,value in forged["card"].items() if key != "card_id"}
                        forged_id = sha256(json.dumps(card_body,sort_keys=True,separators=(",",":")).encode()).hexdigest()
                        forged["card"]["card_id"] = forged["change"]["replacement"] = forged_id
                        del forged["revision_source_sha256"]
                    replacement_digest = saved_digest
                    if scenario != "plain_edit":
                        replacement_digest = sha256(json.dumps(forged,sort_keys=True,separators=(",",":")).encode()).hexdigest()
                        self.check(replacement_digest != saved_digest, "attack recomputed authentic SQLite digest for "+scenario)
                    db.execute("UPDATE opportunity_version SET body=?,model_fingerprint=?,card_id=? WHERE card_id=?",
                               (json.dumps(forged),replacement_digest,forged_id,new_id))
                error = self.http(API+"/"+KEY,409,as_of=decision,known_as_of=imported)
                html_error = self.http(PAGE+"/"+KEY,409,as_of=decision,known_as_of=imported)
                self.check(error == html_error == {"error":"OPPORTUNITY_INTEGRITY_MISMATCH"}
                           and self.opportunity(CUTOFF,imported) == original_historical,
                           "native JSON and page refuse "+scenario+" while old historical query still reads")
        self.check(rows(self.state) == after_rows and sha(self.state/DB) == stored_hash,
                   "integrity exercise leaves the browser replay archive intact")
        self.check(hashes == {str(p.relative_to(PROJECT)):sha(p) for p in names},
                   "official runtime and all frozen inputs stayed byte-identical")
        return {"status":"PASS","checks_passed":len(self.checks),"checks":self.checks,
                "commands":self.commands,"http_requests":self.requests,
                "historical_card_id":original_historical["card"]["card_id"],
                "previous_card_id":original_latest["card"]["card_id"],"supplement_card_id":new_id,
                "original_row_count":len(original_rows),"new_row_count":len(after_rows),
                "archival_source_at":record["source_capture_at"],"decision_at":decision,"received_at":imported,
                "source_sha256":hashes}


if __name__=="__main__":
    label, = sys.argv[1:]
    if label in (".","..","") or Path(label).name != label:
        raise SystemExit("Supply an unused Wave 22 run folder")
    folder=HERE/label
    folder.mkdir()
    v=Verify(folder)
    try:
        result=v.run()
    except Exception as error:
        v.write("verification.json",{"status":"ISSUES","error":repr(error),"checks":v.checks,
                                      "commands":v.commands,"http_requests":v.requests})
        raise
    v.write("verification.json",result)
    print("PASS",result["checks_passed"],"checks,",len(result["http_requests"]),"native HTTP requests")
