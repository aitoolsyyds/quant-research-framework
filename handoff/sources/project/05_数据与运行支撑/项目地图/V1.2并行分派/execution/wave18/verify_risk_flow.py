"""Use the official Portal and explicit 03 CLI in a fresh project mirror."""
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from difflib import unified_diff
from hashlib import sha256
import json
from pathlib import Path
import selectors
import shutil
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
AREA = Path("05_数据与运行支撑")
PORTAL = AREA / "Investment_OS_2.0"
LANES = AREA / "项目地图/V1.2并行分派"
CONTROL = AREA / "项目地图/V1.2中控联调"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
CONFIG = PORTAL / "domains/user_config"
CATALOG = CONFIG / "research_packets.json"
API = "/api/user-config"
HISTORY_API = "/api/admitted-research-history/"
FILES = ("replay.py", "routes.py")
CAPITAL = "1000.00"
SETTINGS = {
    "budget": CAPITAL, "currency": "USD", "risk_preference": "verification only; same numeric limits",
    "max_order_qty": "999999", "max_positions": 50, "max_position_pct": "100",
    "max_gross_exposure_pct": "100", "max_drawdown_pct": "100",
    "limit_action": "block_new", "drawdown_action": "block_new",
}
CLIENT = build_opener(ProxyHandler({}))


def file_hash(path):
    return sha256(path.read_bytes()).hexdigest()


def body_hash(body):
    return sha256(json.dumps(body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def dump(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n")


def patch_bytes():
    content = ""
    for name in FILES:
        content += "".join(unified_diff((HERE / "baseline" / name).read_text().splitlines(keepends=True),
                                       (HERE / "candidate" / name).read_text().splitlines(keepends=True),
                                       f"a/{CONFIG / name}", f"b/{CONFIG / name}"))
    return content


def source_files():
    relatives = [PORTAL / "serve.py", CATALOG] + [NATIVE / file for file in
                 ("historical_portfolio.py", "historical_risk.py", "paper_ledger.py")]
    for path in (PORTAL / "domains", PORTAL / "apps"):
        relatives.extend(file.relative_to(PROJECT) for file in (PROJECT / path).rglob("*")
                         if file.is_file() and not any(part == "__pycache__" for part in file.parts)
                         and file.suffix != ".pyc")
    relatives += [LANES / "portal/history.py", LANES / "portal/performance.py",
                  LANES / "selection/selection.py", CONTROL / "historical_03_to_04.py"]
    p1 = AREA / "项目地图/V1.2_P1共用测试包_1.0.0"
    relatives.extend(p1 / name for name in ("verify.py", "contract.schema.json", "expected.json", "fixture.json",
                                            "local_receipt.json", "manifest.json"))
    first = Path("01_投资目标与研究/V1.2判断卡制作")
    relatives.extend(first / name for name in ("research_handoff.py", "local_receipt.json"))
    research = LANES / "research"
    relatives.extend(research / name for name in (
        "real_handoff.py", "RESULT.json", "run/input.json",
        "run/01_value_initial.json", "run/01_value_withdraw.json", "run/01_value_revised.json",
        "run/01_short_preliminary.json", "run/01_short_final.json",
        "run/05_initial.json", "run/05_preliminary.json", "run/05_number_revision.json", "run/05_final.json",
        "wave6/RESULT.json", "wave6/replay.json", "wave6/public_sources.json",
        "wave8/RESULT.json", "wave8/temporary_intake.json", "wave10/RESULT.json", "wave10/replay.json",
    ))
    for record in read(PROJECT / CATALOG)["packets"].values():
        relatives.extend(Path(record[key]["path"]) for key in ("packet", "controller_history_receipt"))
    return dict.fromkeys(relatives)


def counts(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        tables = {name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result = {name: db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0] if name in tables else 0
                  for name in ("portfolio_runs", "portfolio_events", "replay_admissions", "replay_review_evidence")}
        result["risk_denials"] = db.execute("SELECT COUNT(*) FROM portal_records WHERE kind='replay_risk_denial'").fetchone()[0]
        return result


class Run:
    def __init__(self, out):
        self.out = out
        self.mirror = out / "mirror"
        self.portal = self.mirror / PORTAL
        self.checks = []
        self.evidence = []
        self.http = []
        self.states = []
        self.api = None
        self.packet = next(row for row in read(PROJECT / CATALOG)["packets"].values()
                           if row["experiment_id"].endswith(":Mom12m"))
        self.db = None

    def check(self, name, condition):
        assert condition, name
        self.checks.append(name)

    def cmd(self, label, args, *, expected=0, cwd=None, is_json=True):
        cwd = cwd or self.portal
        args = [str(item) for item in args]
        process = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=20)
        log = self.out / (label + ".log")
        log.write_text(process.stdout + process.stderr)
        self.evidence.append({"label": label, "argv": args, "cwd": str(cwd), "exit_code": process.returncode,
                              "log": str(log)})
        self.check(label + " exit", process.returncode == expected)
        return json.loads(process.stdout) if is_json else process.stdout

    def native(self, label, operation, *args, expected=0, pinned=None):
        command = [sys.executable, "-B", "-m", "domains.user_config.replay", "--policy-db", self.db, operation]
        if operation == "start":
            ref = self.packet["packet"]
            command += ["--policy-scope", "value", "--packet", self.mirror / ref["path"], "--packet-sha256", ref["sha256"]]
            if pinned:
                command += ["--expected-policy-id", pinned["config_id"]]
        return self.cmd(label, [*command, *args], expected=expected)

    def publish(self, label, runid, seq, *, expected=0):
        return self.cmd(label, [sys.executable, "-B", "-m", "domains.historical_performance.admitted",
                        "--state-dir", self.db.parent, "publish", "--source-run-id", runid,
                        "--event-upper-seq", seq, "--experiment-id", self.packet["experiment_id"],
                        "--policy-scope", "value"], expected=expected)

    @contextmanager
    def serve(self, name, state_dir):
        args = [sys.executable, "-u", "-B", "serve.py", "--port", "0", "--state-dir", str(state_dir)]
        log_path = self.out / (name + ".log")
        with log_path.open("w") as stderr, subprocess.Popen(args, cwd=self.portal, stdout=subprocess.PIPE,
                                                           stderr=stderr, text=True) as proc:
            try:
                with selectors.DefaultSelector() as ready:
                    ready.register(proc.stdout, selectors.EVENT_READ)
                    self.check(name + " start ready", bool(ready.select(timeout=15)))
                    line = proc.stdout.readline().strip()
                self.check(name + " original Portal URL", line.startswith("Investment OS: http://127.0.0.1:"))
                address = urlsplit(line.removeprefix("Investment OS: "))
                self.api = f"http://{address.netloc}"
                self.db = state_dir / "policies.sqlite3"
                yield
            finally:
                proc.terminate()
                proc.wait(timeout=10)
                self.evidence.append({"label": name, "argv": args, "pid": proc.pid, "cwd": str(self.portal),
                                      "exit_code": proc.returncode, "log": str(log_path), "shutdown": "SIGTERM"})
                self.api = None
        self.check(name + " deliberate shutdown", proc.returncode == -15)

    def request(self, label, path, *, expected=200, query=None, body=None, csrf=None):
        url = self.api + path + ("?" + urlencode(query) if query else "")
        headers = {}
        if body is not None:
            headers = {"Origin": self.api, "X-Portal-CSRF": csrf, "Content-Type": "application/json"}
        request = Request(url, None if body is None else json.dumps(body).encode(), headers=headers)
        try:
            response = CLIENT.open(request, timeout=8)
        except HTTPError as error:
            response = error
        with response:
            content = response.read()
            self.http.append({"label": label, "port": urlsplit(url).port, "path": request.selector,
                              "method": request.get_method(),
                              "status": response.status})
            self.check(label + " HTTP", response.status == expected)
        return json.loads(content)

    def config(self, label, *, at=None, scope="value"):
        query = {"strategy": scope}
        if at is not None:
            query["at"] = at
        return self.request(label, API, query=query)

    def activate(self, label, settings, *, scope="value"):
        state = self.config(label + "_before_draft", scope=scope)
        csrf = state["csrf_token"]
        draft = self.request(label + "_save_draft", API, expected=201, csrf=csrf,
                             body={"action": "draft", "strategy": scope, "settings": settings,
                                   "expected_revision": state["revision"]})
        result = self.request(label + "_activate", API, expected=201, csrf=csrf,
                              body={"action": "activate", "strategy": scope, "expected_revision": draft["config_id"],
                                    "draft_id": draft["config_id"], "draft_sha256": body_hash(draft), "confirmed": True})
        self.check(label + " policy and exact draft hash", result["confirmation"]["draft_sha256"] == body_hash(draft)
                   and result["draft_id"] == draft["config_id"] and result["strategy_id"] == scope)
        return result

    def snapshot(self, label):
        value = counts(self.db)
        self.states.append({"label": label, **value})
        return value

    def rejection_read(self, label, decision_id, *, at=None, expected=200, scope="value"):
        query = {"strategy": scope, "decision_id": decision_id}
        if at:
            query["at"] = at
        return self.request(label, API + "/replay-denial", query=query, expected=expected)


def previous_tick(at):
    return (datetime.fromisoformat(at.replace("Z", "+00:00")) - timedelta(microseconds=1)).isoformat()


def run_tests(out):
    session = Run(out)
    check = session.check
    before = {str(path): file_hash(PROJECT / path) for path in source_files()}
    for path in before:
        destination = session.mirror / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, destination)
    check("both review baselines match current canonical files",
          all(file_hash(HERE / "baseline" / file) == before[str(CONFIG / file)] for file in FILES))

    with session.serve("original_portal_baseline", out / "baseline_state"):
        blocked = session.activate("original_strict_limit", {**SETTINGS, "max_positions": 0})
        before_start = file_hash(session.db)
        failure = session.native("original_block_new", "start", expected=2)
        check("original no-write block starts from effective policy",
              failure["reason"] == "TARGET_POSITION_LIMIT_EXCEEDED" and file_hash(session.db) == before_start
              and blocked == session.config("original_effective_policy")["effective"])
        check("original refusal has no persisted risk or native ledger evidence",
              "decision" not in failure and not any(session.snapshot("original_block_no_ledger").values()))

    patch = HERE / "03_risk_decisions.patch"
    session.cmd("patch_dry_run", ["patch", "-p1", "-f", "--dry-run", "-i", patch],
                cwd=session.mirror, is_json=False)
    session.cmd("patch_apply_in_mirror", ["patch", "-p1", "-f", "-i", patch],
                cwd=session.mirror, is_json=False)
    check("two approved patch files exactly match candidate bytes; all other mirrored files exact",
          all(file_hash(session.mirror / path) == (file_hash(HERE / "candidate" / Path(path).name)
              if Path(path).parent == CONFIG and Path(path).name in FILES else checksum) for path, checksum in before.items()))

    active_state = out / "candidate_state"
    with session.serve("candidate_portal_first", active_state):
        first = session.activate("strict_v1", {**SETTINGS, "max_positions": 0})
        retained = file_hash(session.db)
        legacy = session.native("candidate_legacy_unpinned_block", "start", expected=2)
        check("candidate legacy start has the original response and still writes no bytes",
              legacy == failure and file_hash(session.db) == retained)
        result = session.native("strict_v1_refusal", "start", pinned=first, expected=2)
        decision = result["decision"]
        decision_id = decision["decision_id"]
        check("block records exact named policy, approval provenance and pre-ledger target reason",
              result["reason"] == decision["evidence"]["reason"] == failure["reason"]
              and result["evidence"] == decision["evidence"]["details"] == failure["evidence"]
              and decision["policy_id"] == first["config_id"] and decision["policy_sha256"] == body_hash(first)
              and decision["research_packet"]["packet_sha256"] == session.packet["packet"]["sha256"]
              and decision["execution_permitted"] is False and decision["status"] == "risk_rejected")
        initial_counts = session.snapshot("strict_refusal")
        check("strict limit created one evidence record and zero native or review rows",
              initial_counts["risk_denials"] == 1 and sum(initial_counts.values()) == 1)
        retained = file_hash(session.db)
        duplicate = session.native("strict_v1_duplicate", "start", pinned=first, expected=2)
        check("same snapshot repeats exact decision without writing any SQLite bytes",
              duplicate == result and file_hash(session.db) == retained)
        check("receipt is hidden one microsecond before recorded time", session.rejection_read("too_early", decision_id,
              at=previous_tick(decision["recorded_at"]), expected=404)["error"] == "REPLAY_DECISION_UNAVAILABLE")
        check("decision is visible at exact recorded time", session.rejection_read("at_first_visibility", decision_id,
              at=decision["recorded_at"])["decision"] == decision)
        session.rejection_read("scope_rejected", decision_id, expected=404, scope="short_term")
        session.rejection_read("invalid_decision_id", "z", expected=400)

        same_rules_new = session.activate("strict_v2_same_values", {**SETTINGS, "max_positions": 0})
        retained = file_hash(session.db)
        stale = session.native("strict_v1_after_v2", "start", pinned=first, expected=2)
        check("old snapshot is refused before any new writes", stale["reason"] == "POLICY_VERSION_CHANGED"
              and stale["evidence"] == {"prepared_version": first["config_id"], "observed_version": same_rules_new["config_id"]}
              and file_hash(session.db) == retained)
        again = session.native("strict_v2_refusal", "start", pinned=same_rules_new, expected=2)["decision"]
        check("matching field values in two revisions give same risk outcome and two distinct decisions",
              again["evidence"] == decision["evidence"] and again["decision_id"] != decision_id
              and again["policy_sha256"] != decision["policy_sha256"] and again["candidate_id"] != decision["candidate_id"]
              and again["policy_id"] == same_rules_new["config_id"])
        check("still no native event after second refusal",
              session.snapshot("strict_v2_refusal") == {**initial_counts, "risk_denials": 2})

        review_policy = session.activate("drawdown_pause", {**SETTINGS, "max_drawdown_pct": "0",
                                                            "drawdown_action": "pause_and_review"})
        paused = session.native("drawdown_manual_review", "start", pinned=review_policy, expected=2)
        check("separate drawdown action paused before creating a native ledger",
              paused["reason"] == "MANUAL_REVIEW_REQUIRED" and paused["review"]["execution_permitted"] is False
              and paused["review"]["policy_id"] == review_policy["config_id"]
              and paused["review"]["evidence"]["reason"] == "DRAWDOWN_LIMIT_EXCEEDED"
              and paused["review"]["evidence"]["trigger"] == "drawdown_action"
              and session.snapshot("drawdown_pause") == {**initial_counts, "risk_denials": 2, "replay_review_evidence": 1})
        check("replay of pending manual review produces the same non-executable receipt",
              session.native("drawdown_manual_review_duplicate", "start", pinned=review_policy, expected=2) == paused)

        allowed = session.activate("admit_value", SETTINGS)
        retained = file_hash(session.db)
        budget_fail = session.native("budget_before_audit", "start", "--capital", "1000.01", pinned=allowed, expected=2)
        check("budget refuses before native rows or denial journal writes",
              budget_fail["reason"] == "BUDGET_EXCEEDED" and file_hash(session.db) == retained)
        accepted = session.native("actual_admit", "start", "--capital", CAPITAL, pinned=allowed)
        receipt = accepted["admission"]
        run_id = receipt["run_id"]
        opened = session.native("actual_open", "read", "--run-id", run_id)
        book = opened["book"]
        last = book["events"][-1]
        check("admission, 03 ledger config, effective 04 account policy and licensed catalog point to same version",
              accepted["replayed"] is False and opened["admission"] == receipt and receipt["policy_id"] == allowed["config_id"]
              and book["config"]["portal_policy"]["configuration"] == allowed
              and receipt["policy_sha256"] == body_hash(allowed) == book["config"]["portal_policy"]["sha256"]
              and receipt["risk_audit"]["observations"] == len(book["events"])
              and receipt["research_packet"]["packet_sha256"] == decision["research_packet"]["packet_sha256"])
        retained = file_hash(session.db)
        accepted2 = session.native("actual_admit_duplicate", "start", "--capital", CAPITAL, pinned=allowed)
        check("same admitted policy and capital return exact earlier admission with no SQLite bytes changed",
              accepted2["replayed"] is True and accepted2["admission"] == receipt and file_hash(session.db) == retained)
        check("failed candidate cannot be opened as an admitted native run",
              session.native("failed_candidate_read", "read", "--run-id", decision["candidate_id"], expected=2)
              ["reason"] == "ADMITTED_RUN_UNKNOWN")
        check("failed candidate cannot produce a Portal report",
              session.publish("failed_candidate_publish", decision["candidate_id"], last["event_upper_seq"], expected=2)
              ["reason"] == "ADMITTED_RUN_UNKNOWN")
        check("accepted run matches exact single native run and audit",
              session.snapshot("first_accepted") == {**initial_counts, "risk_denials": 2, "replay_review_evidence": 1,
              "portfolio_runs": 1, "portfolio_events": len(book["events"]), "replay_admissions": 1})

        same_allowed = session.activate("admit_same_fields_new_revision", SETTINGS)
        admitted_again = session.native("same_fields_distinct_admission", "start", "--capital", CAPITAL, pinned=same_allowed)
        other_receipt = admitted_again["admission"]
        other = session.native("same_fields_distinct_read", "read", "--run-id", other_receipt["run_id"])["book"]
        check("new policy with same values has identical historical snapshots and unique policy and run identities",
              admitted_again["replayed"] is False and other_receipt["run_id"] != run_id
              and other_receipt["policy_id"] != receipt["policy_id"] and other_receipt["policy_sha256"] != receipt["policy_sha256"]
              and other["events"] == book["events"] and other_receipt["risk_audit"] == receipt["risk_audit"])

        state = session.config("before_withdrawal")
        withdrawal = session.request("actual_withdrawal", API, expected=201, csrf=state["csrf_token"],
                                     body={"action": "withdraw", "strategy": "value", "expected_revision": state["revision"],
                                           "active_id": same_allowed["config_id"], "confirmed": True})
        check("withdrawal affects new starts but was not backfilled into earlier policy history",
              withdrawal["supersedes"] == same_allowed["config_id"]
              and session.config("before_withdraw_asof", at=previous_tick(withdrawal["effective_at"]))["effective"] == same_allowed
              and session.config("at_withdraw_asof", at=withdrawal["effective_at"])["effective_status"] == "withdrawn")
        retained = file_hash(session.db)
        after = session.native("withdrawn_blocks_duplicate_start", "start", "--capital", CAPITAL,
                               pinned=same_allowed, expected=2)
        check("withdrawn config is refused even for an already-admitted exact replay",
              after["reason"] == "POLICY_NOT_AVAILABLE" and after["evidence"]["policy_status"] == "withdrawn"
              and file_hash(session.db) == retained)
        check("withdrawal preserves first admitted native book",
              session.native("read_after_withdrawal", "read", "--run-id", run_id) == opened)
        check("withdrawal preserves first risk decision as historical evidence",
              session.rejection_read("historical_denial_after_withdrawal", decision_id)["decision"] == decision)

        published = session.publish("publish_actual_through_original_04", run_id, last["event_upper_seq"])
        at = published["feedback"]["available_at"]
        unseen = session.request("history_before_feedback", HISTORY_API + run_id,
                                 query={"decision_at": previous_tick(at)})
        check("original Portal honors actual report feedback clock", unseen["status"] == "not_yet_available")
        portal_view = session.request("original_admitted_history_readback", HISTORY_API + run_id, query={"decision_at": at})
        check("original Portal feedback binds 03 final snapshot and policy after withdrawal",
              portal_view["status"] == "available" and portal_view["run"]["policy_id"] == receipt["policy_id"]
              and portal_view["run"]["policy_sha256"] == receipt["policy_sha256"]
              and portal_view["run"]["source_ledger_id"] == last["ledger_id"]
              and portal_view["report"]["closing_nav"] == last["nav_exact"]
              and portal_view["config"]["policy_snapshot"] == allowed)
        session.request("no_history_for_failed_03_run", HISTORY_API + decision["candidate_id"], expected=404)
    with session.serve("candidate_portal_reopen", active_state):
        check("reopen reads exact risk denial", session.rejection_read("reopen_denial", decision_id)["decision"] == decision)
        check("reopen reads exact admitted report at same clock",
              session.request("reopen_original_report", HISTORY_API + run_id, query={"decision_at": at}) == portal_view)
        final_counts = session.snapshot("final_reopened")
        check("reopened SQLite balances between decision types",
              final_counts == {"portfolio_runs": 2, "portfolio_events": len(book["events"]) * 2,
                               "replay_admissions": 2, "replay_review_evidence": 1, "risk_denials": 2})
    check("canonical source inputs remain byte-identical", all(file_hash(PROJECT / path) == checksum for path, checksum in before.items()))
    dump(out / "decision.json", decision)
    dump(out / "admitted_readback.json", portal_view)
    dump(out / "verification.json", {
        "status": "PASS", "checks": session.checks, "commands": session.evidence, "http": session.http,
        "counts": session.states, "source_seals": before, "approved_packet": session.packet,
        "distinct_denial": again, "withdrawal": withdrawal, "same_event_snapshot": {
            "run_ids": [run_id, other_receipt["run_id"]], "policy_ids": [receipt["policy_id"], other_receipt["policy_id"]],
            "ledger_id": last["ledger_id"], "event_upper_seq": last["event_upper_seq"], "closing_nav": last["nav_exact"]},
    })
    print(f"PASS {len(session.checks)} checks, {len(session.evidence)} native/Portal processes, {len(session.http)} HTTP requests")


def main():
    if sys.argv[1] == "--build-patch":
        (HERE / "03_risk_decisions.patch").write_text(patch_bytes())
    else:
        target = (HERE / sys.argv[1]).resolve()
        assert target.parent == HERE and not target.exists()
        target.mkdir()
        run_tests(target)


if __name__ == "__main__":
    main()
