"""Run the canonical Portal and native 03 CLI, then prove the isolated 04/Portal handoff."""
from contextlib import closing, contextmanager
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from admitted_history import AdmittedHistory, API, CONTROL, HERE, PORTAL, PROJECT, document, instant, load_source, replay

sys.path.insert(0, str(HERE.parent / "wave8"))
from verify_wave8 import Scope, app, write


CASES = (("Mom12m", "value"), ("AssetGrowth", "short_term"))
VERIFY_CANONICAL = CONTROL / "portal_canonical_acceptance/policy_replay_03_receipt.json"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def get(port, route, **query):
    url = f"http://127.0.0.1:{port}{route}"
    try:
        response = urlopen(url + ("?" + urlencode(query) if query else ""), timeout=8)
    except HTTPError as error:
        response = error
    with response:
        return response.status, json.load(response)


def counts(db):
    if not db.exists():
        return {}
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as cx:
        return dict(cx.execute("SELECT kind, COUNT(*) FROM portal_records GROUP BY kind"))


def canonical_windows(port, cutoff):
    root = "/api/research-history"
    status, catalog = get(port, root)
    assert status == 200 and len(catalog["windows"]) == 2
    views = {}
    for window in catalog["windows"]:
        key = window["key"]
        code, listing = get(port, root, window=key)
        assert code == 200
        for strategy in listing["strategies"]:
            name = strategy["key"]
            status, view = get(port, f"{root}/{name}", window=key, decision_at=cutoff)
            assert status == 200 and view["feedback"]["status"] == "available"
            views[f"{key}/{name}"] = view
    assert len(views) == 4
    return {"catalog": catalog, "views": views}


def receipt(db, run_id):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as cx:
        total, low, upper = cx.execute(
            "SELECT COUNT(*), MIN(seq), MAX(seq) FROM portfolio_events WHERE run_id=?", (run_id,)).fetchone()
        assert total > 0 and low == 0 and upper == total - 1
        snapshot, = cx.execute("SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq=?",
                               (run_id, upper)).fetchone()
        return json.loads(snapshot)


class Commands:
    def __init__(self, db, history_db):
        self.db, self.history_db = db, history_db
        self.log = []
        self.native = [sys.executable, "-B", "-m", "domains.user_config.replay"]
        self.preview = [sys.executable, "-B", str(HERE / "admitted_history.py"), "--history-db", str(history_db)]

    def run(self, cmd, *, cwd=PROJECT, expected=0):
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=15)
        self.log.append({"command": cmd, "cwd": str(cwd), "exit_code": p.returncode, "stderr": p.stderr})
        assert p.returncode == expected, (cmd, p.stderr, p.stdout)
        return json.loads(p.stdout)

    def native_call(self, *args, expected=0):
        return self.run(self.native + ["--policy-db", str(self.db), *args], cwd=PORTAL, expected=expected)

    def start(self, packet, scope, *args, expected=0):
        return self.native_call("start", "--packet", str(PROJECT / packet["path"]), "--packet-sha256", packet["sha256"],
                                "--policy-scope", scope, *args, expected=expected)

    def publish(self, run_id, seq, experiment, scope, *, db=None, expected=0):
        return self.run(self.preview + ["publish", "--policy-db", str(db or self.db), "--source-run-id", run_id,
                                        "--event-upper-seq", str(seq), "--experiment-id", experiment, "--policy-scope", scope],
                        expected=expected)

    @contextmanager
    def serve(self):
        args = self.preview + ["serve", "--port", "0"]
        with subprocess.Popen(args, cwd=PROJECT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
            try:
                ready = process.stdout.readline().strip()
                prefix = "Investment OS: "
                assert ready.startswith(prefix + "http://127.0.0.1:")
                yield urlsplit(ready.removeprefix(prefix)).port
            finally:
                process.terminate()
                _, stderr = process.communicate(timeout=8)
                self.log.append({"command": args, "cwd": str(PROJECT), "exit_code": process.returncode,
                                 "intentional": "SIGTERM at end of preview checks", "stderr": stderr})
        assert process.returncode == -15


def check_published(opened, source, policy, archived, published):
    admission = opened["admission"]
    history = published["history"]
    run, report = history["run"], history["performance"]
    last = source["events"][-1]
    assert source == history["original_ledger"]
    assert run["source_run_id"] == admission["run_id"] == source["run_id"]
    assert run["policy_id"] == policy["config_id"] and run["policy_sha256"] == document(policy)[1]
    assert run["started_at"] == run["admitted_at"] and instant(run["admitted_at"]) == instant(admission["admitted_at"])
    assert run["event_upper_seq"] == report["event_upper_seq"] == last["event_upper_seq"] == 7
    assert run["source_book_sha256"] == report["source_ledger_sha256"] == document(source)[1]
    assert run["source_ledger_id"] == report["source_ledger_id"] == last["ledger_id"]
    assert report["ledger_snapshot_sha256"] == document(history["normalized_ledger"])[1]
    assert report["benchmark_input_sha256"] == document(archived["benchmark_inputs"])[1]
    assert report["report_publisher"] == "04"
    for field in ("opening_nav", "closing_nav", "fees", "net_return_pct", "max_drawdown_pct", "valuation_as_of"):
        assert report[field] == archived["performance"][field], field
    assert report["benchmarks"] == archived["performance"]["benchmarks"]
    assert report["valuations"] == archived["performance"]["valuations"]
    assert published["reconciled_fills"] == sum(len(event.get("fills", ())) for event in source["events"])
    feedback = published["feedback"]
    assert instant(report["valuation_as_of"]) < instant(run["admitted_at"]) <= instant(run["registered_at"]) \
           < instant(feedback["available_at"])
    assert instant(report["first_input_complete_at"]) == instant(run["admitted_at"])
    assert feedback["availability_clock"] == "wall_clock_utc" and feedback["report_id"] == report["report_id"]
    assert feedback["hypothesis_assessment"] == "not_evaluated"
    assert history["config"]["budget"] == "1000.00" and history["config"]["policy_snapshot"] == policy
    return {"source_run_id": source["run_id"], "policy_id": admission["policy_id"], "policy_scope": run["policy_scope"],
            "experiment_id": run["strategy_id"], "report_id": report["report_id"], "source_ledger_id": last["ledger_id"],
            "source_book_sha256": run["source_book_sha256"], "event_upper_seq": run["event_upper_seq"],
            "closing_nav": report["closing_nav"], "fees": report["fees"], "max_drawdown_pct": report["max_drawdown_pct"],
            "modeled_fills": published["reconciled_fills"], "valuation_as_of": report["valuation_as_of"],
            "admitted_at": run["admitted_at"], "registered_at": run["registered_at"],
            "feedback_available_at": feedback["available_at"], "market": report["benchmarks"]["market"]["status"],
            "same_universe": report["benchmarks"]["eligible_universe_equal_weight"]["status"]}


def feedback_boundaries(port, summary):
    route = f"{API}/{summary['source_run_id']}"
    times = {key: summary[key] for key in ("valuation_as_of", "registered_at", "feedback_available_at")}
    times["microsecond_before_registration"] = (instant(summary["registered_at"]) - timedelta(microseconds=1)).isoformat()
    times["microsecond_before_feedback"] = (instant(summary["feedback_available_at"]) - timedelta(microseconds=1)).isoformat()
    results = {}
    for key, value in times.items():
        status, data = get(port, route, decision_at=value)
        assert status == 200
        if key == "feedback_available_at":
            assert data["status"] == "available" and data["report"]["report_id"] == summary["report_id"]
            assert data["report"]["event_upper_seq"] == summary["event_upper_seq"]
        else:
            assert data["status"] == "not_yet_available" and "report" not in data and "feedback" not in data
            assert ("registered_at" in data) == (key in {"registered_at", "microsecond_before_feedback"})
        results[key] = {"decision_at": value, "status": data["status"], "registration_visible": "registered_at" in data}
    return results


def run(out):
    assert out.is_relative_to(HERE) and not out.exists()
    out.mkdir(parents=True)
    state = out / "policy_state"
    policy_db, history_db = state / "policies.sqlite3", out / "admitted_history.sqlite3"
    commands = Commands(policy_db, history_db)
    manifest = json.loads(replay.CATALOG.read_bytes())
    packets = {item["experiment_id"].split(":")[-1]: item for item in manifest["packets"].values()}
    old_sources = {VERIFY_CANONICAL, replay.CATALOG, Path(replay.__file__), Path(replay.engine.__file__),
                   PORTAL / "serve.py", PORTAL / "domains/user_config/routes.py", PORTAL / "domains/user_config/store.py",
                   PORTAL / "domains/historical_performance/data.py", PORTAL / "domains/historical_performance/windows.json",
                   PORTAL / "domains/historical_performance/sources.json", CONTROL / "historical_03_to_04.py",
                   HERE.parent / "performance.py", HERE.parent / "history.py"}
    for packet in packets.values():
        old_sources.update(PROJECT / packet[field]["path"] for field in ("packet", "controller_history_receipt"))
    for dir_name in ("historical_portal_run_001", "asset_growth_portal_run_001", "combined_portal_run_001", "overlap_2018_portal_run_001"):
        old_sources.update((CONTROL / dir_name / "portal_receipt.json", CONTROL / dir_name / "history.sqlite3"))
    inputs = {str(path): digest(path) for path in sorted(old_sources)}
    summaries, published, denials, gates, withdrawals = {}, {}, {}, {}, {}
    cutoff = replay.now().isoformat()
    with app(state, commands.log) as port, commands.serve() as preview:
        old_windows = canonical_windows(port, cutoff)
        assert canonical_windows(preview, cutoff) == old_windows
        value, short = Scope(port, "value"), Scope(port, "short_term")
        review_policy = value.publish(limit_action="pause_and_review", max_order_qty="0.01")
        review = commands.start(packets["Mom12m"]["packet"], "value", expected=2)
        assert review["reason"] == "MANUAL_REVIEW_REQUIRED" and review["review"]["policy_id"] == review_policy["config_id"]
        scopes = {"value": value, "short_term": short}
        settings = {"value": value.publish(), "short_term": short.publish(budget="1250.00")}
        opened, sources, original_reports = {}, {}, {}
        for label, scope in CASES:
            item = packets[label]
            opened[label] = commands.start(item["packet"], scope, "--capital", "1000.00")
            assert opened[label]["status"] == "accepted"
            run_id = opened[label]["admission"]["run_id"]
            bound = commands.native_call("read", "--run-id", run_id)
            assert bound["admission"] == opened[label]["admission"]
            assert bound["book"]["events"][-1] == receipt(policy_db, run_id)
            sources[label] = bound["book"]
            original_reports[label] = json.loads((PROJECT / item["controller_history_receipt"]["path"]).read_bytes())["history"]
            assert get(preview, f"{API}/{run_id}") == (404, {"error": "ADMITTED_HISTORY_UNKNOWN"})
            write(out / f"{label}_03_admission_and_book.json", bound)

        mom, ag = (sources[key]["run_id"] for key, _ in CASES)
        wrong_seq = commands.publish(mom, 6, packets["Mom12m"]["experiment_id"], "value", expected=2)
        wrong_experiment = commands.publish(mom, 7, packets["AssetGrowth"]["experiment_id"], "value", expected=2)
        wrong_scope = commands.publish(ag, 7, packets["AssetGrowth"]["experiment_id"], "value", expected=2)
        no_review = commands.publish(review["review"]["candidate_id"], 7, packets["Mom12m"]["experiment_id"],
                                     "value", expected=2)
        assert [item["reason"] for item in (wrong_seq, wrong_experiment, wrong_scope, no_review)] == [
            "ADMISSION_EVENT_UPPER_SEQ_MISMATCH", "HISTORICAL_EXPERIMENT_MISMATCH",
            "ADMISSION_POLICY_SCOPE_MISMATCH", "ADMITTED_RUN_UNKNOWN"]
        denials.update(wrong_seq=wrong_seq, wrong_experiment=wrong_experiment, wrong_scope=wrong_scope, review_only=no_review)

        negative_db = out / "negative/policies.sqlite3"
        negative_db.parent.mkdir()
        copyfile(policy_db, negative_db)
        raw = json.loads((PROJECT / packets["Mom12m"]["packet"]["path"]).read_bytes())
        native_only = replay.engine.persist(negative_db, raw)
        assert native_only["run_id"] == packets["Mom12m"]["source_run_id"] != mom
        denial = commands.publish(native_only["run_id"], 7, packets["Mom12m"]["experiment_id"], "value",
                                  db=negative_db, expected=2)
        assert denial["reason"] == "ADMITTED_RUN_UNKNOWN"
        denials["native_only"] = denial

        with closing(sqlite3.connect(negative_db)) as cx, cx:
            cx.execute("UPDATE replay_admissions SET digest=? WHERE run_id=?", ("invalid-test-digest", mom))
        denial = commands.publish(mom, 7, packets["Mom12m"]["experiment_id"], "value", db=negative_db, expected=2)
        assert denial["reason"] == "LOCAL_ADMISSION_INTEGRITY_FAILED"
        denials["damaged_admission"] = denial
        denial = commands.publish(mom, 7, packets["Mom12m"]["experiment_id"], "value",
                                  db=HERE.parent / "wave8/validation/policies.sqlite3", expected=2)
        assert denial["reason"] == "ISOLATED_DATABASE_REQUIRED" and not history_db.exists()
        denials["protected_db"] = denial

        for label, scope in CASES:
            run_id = sources[label]["run_id"]
            experiment = packets[label]["experiment_id"]
            if scope == "short_term":
                withdrawals[scope] = scopes[scope].withdraw(settings[scope])
                source = load_source(policy_db, run_id, 7, experiment, scope)
                registered = AdmittedHistory(history_db).register(source)
                status, before = get(preview, f"{API}/{run_id}")
                assert status == 200 and before["status"] == "not_yet_available"
                assert before["registered_at"] == registered["registered_at"] and "report" not in before
                gates["recorded_without_feedback"] = before
            source_hash = digest(policy_db)
            result = commands.publish(run_id, 7, experiment, scope)
            assert digest(policy_db) == source_hash
            assert commands.publish(run_id, 7, experiment, scope) == result
            if scope == "value":
                withdrawals[scope] = scopes[scope].withdraw(settings[scope])
                assert commands.publish(run_id, 7, experiment, scope) == result
            else:
                assert result["history"]["run"]["registered_at"] == registered["registered_at"]
            assert scopes[scope].effective()[1]["status"] == "withdrawn"
            stopped = commands.start(packets[label]["packet"], scope, "--capital", "1000.00", expected=2)
            assert stopped["reason"] == "POLICY_NOT_AVAILABLE" and stopped["evidence"]["policy_status"] == "withdrawn"
            denials[f"{scope}_new_admission_after_withdrawal"] = stopped
            assert commands.native_call("read", "--run-id", run_id)["book"] == sources[label]
            summary = check_published(opened[label], sources[label], settings[scope], original_reports[label], result)
            summaries[label], published[label] = summary, result
            gates[label] = feedback_boundaries(preview, summary)
            write(out / f"{label}_04_report.json", result["history"]["performance"])
            write(out / f"{label}_portal_publication.json", result)

        assert instant(summaries["Mom12m"]["feedback_available_at"]) < instant(withdrawals["value"]["saved_at"])
        assert instant(summaries["AssetGrowth"]["admitted_at"]) < instant(withdrawals["short_term"]["saved_at"]) \
            < instant(summaries["AssetGrowth"]["registered_at"])
        assert canonical_windows(port, cutoff) == canonical_windows(preview, cutoff) == old_windows
        assert get(preview, f"{API}/not-a-run")[0] == 400
        assert get(preview, f"{API}/{mom}", decision_at="2021-08-02T13:30:00")[0] == 400
        assert get(preview, f"{API}/{mom}", history_db=str(negative_db))[0] == 400
        try:
            urlopen(Request(f"http://127.0.0.1:{preview}{API}/{mom}", data=b"{}"), timeout=6)
        except HTTPError as error:
            assert error.status == 405
        else:
            raise AssertionError("preview accepted a publication write")
        assert counts(history_db) == {"config": 2, "publication": 2, "report": 2, "run": 2}

    with app(state, commands.log) as portal, commands.serve() as preview:
        assert canonical_windows(portal, cutoff) == canonical_windows(preview, cutoff) == old_windows
        for label, scope in CASES:
            assert Scope(portal, scope).effective()[1]["status"] == "withdrawn"
            assert feedback_boundaries(preview, summaries[label]) == gates[label]
            assert commands.native_call("read", "--run-id", summaries[label]["source_run_id"])["book"] == sources[label]
            item = summaries[label]
            native_view = commands.run(commands.preview + ["read", "--source-run-id", item["source_run_id"],
                                                            "--decision-at", item["feedback_available_at"]])
            assert native_view["report"] == published[label]["history"]["performance"]
            assert native_view["feedback"] == published[label]["feedback"]

    for db in (policy_db, history_db):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as connection:
            assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    assert all(digest(Path(path)) == value for path, value in inputs.items())
    result = {"status": "PASS", "verified_at_melbourne": replay.now().astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
              "runs": summaries, "withdrawals": withdrawals, "denials": denials, "feedback_boundaries": gates,
              "legacy_windows": {key: {"report_id": view["report"]["report_id"], "closing_nav": view["report"]["closing_nav"]}
                                 for key, view in old_windows["views"].items()},
              "legacy_window_responses_identical": True, "source_hashes_before_and_after": inputs, "commands": commands.log,
              "history_rows": counts(history_db), "both_sqlite_integrity_checks": "ok", "restart_readback": True}
    write(out / "verification.json", result)
    print(json.dumps({k: result[k] for k in ("status", "runs", "legacy_windows", "history_rows")}, ensure_ascii=False))


if __name__ == "__main__":
    run(Path(sys.argv[1]).resolve())
