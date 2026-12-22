"""Verify a managed-state feedback candidate against actual old and newly published runs."""
from collections import Counter
from contextlib import closing
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from feedback_intake import HERE, PORTAL, PROJECT, RECIPIENTS, admitted, document, instant, replay

sys.path.insert(0, str(HERE.parent / "wave6"))
from verify_wave6 import Config, app, write


LANES = HERE.parents[1]
CONTROL = HERE.parents[2] / "V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2"
TARGETS = LANES / "selection/moderator_score_reproduction"
OLD_CARD = LANES / "research/moderator_verify_001/01_value_initial.json"
OLD_SNAPSHOT = LANES / "research/moderator_verify_001/05_initial.json"
sys.path.insert(0, str(LANES / "research"))
import real_handoff

DBS = ("policies.sqlite3", "admitted_history.sqlite3")
FIELDS = ("strategy_id", "report_id", "policy_id", "target_set_sha256")


def load(path):
    return json.loads(path.read_bytes())


def hash_file(path):
    return sha256(path.read_bytes()).hexdigest()


def count_rows(path):
    if not path.exists():
        return {}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return dict(db.execute("SELECT kind, COUNT(*) FROM portal_records GROUP BY kind"))


def portal_at(port, source_run_id, cutoff):
    url = f"http://127.0.0.1:{port}{admitted.API}/{source_run_id}?{urlencode({'decision_at':cutoff})}"
    with urlopen(url, timeout=8) as response:
        assert response.status == 200
        return json.load(response)


class Commands:
    def __init__(self, receipt_db):
        self.db = receipt_db
        self.records = []
        self.lane = [sys.executable, "-B", str(HERE/"feedback_intake.py"), "--receipt-db", str(receipt_db)]

    def run(self, args, cwd=PROJECT, expected=0):
        process = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=16)
        self.records.append({"command": args, "cwd": str(cwd), "exit_code": process.returncode, "stderr": process.stderr})
        assert process.returncode == expected, (args, process.stdout, process.stderr)
        return json.loads(process.stdout)

    def source(self, operation, state, run_id, at, *, expected=0, **fields):
        args = {"state_dir": str(state), "source_run_id": run_id, "as_of": at, **fields}
        flags = [value for key, item in args.items() for value in ("--" + key.replace("_", "-"), item)]
        return self.run(self.lane + [operation, *flags], expected=expected)

    def receive(self, state, binding, consumer, at, *, expected=0, **fields):
        return self.source("receive", state, binding["source_run_id"], at, expected=expected, consumer=consumer,
                           **{**{key: binding[key] for key in FIELDS}, **fields})

    def module(self, module, *args):
        return self.run([sys.executable, "-B", "-m", f"domains.{module}", *args], cwd=PORTAL)


def wait_before(at):
    return (instant(at) - timedelta(microseconds=1)).isoformat()


def unchanged_01():
    card = load(OLD_CARD)
    snapshot = load(OLD_SNAPSHOT)
    rebuilt = real_handoff.judge(snapshot, card["card"]["snapshot_sha256"], card["card"]["path"])
    assert rebuilt == card
    return rebuilt


def original_targets(binding, source_book):
    assert [target["target_id"] for target in binding["original_target_versions"]] == [
        event["target_id"] for event in source_book["events"] if event["kind"] == "rebalance"]
    for item in binding["original_target_versions"]:
        original = load(TARGETS/f"{item['factor_id']}-{item['period_id']}.json")
        assert original["target_id"] == item["target_id"]
        assert all(original["target"][key] == item[key] for key in
                   ("batch_id", "decision_at", "period_id", "factor_id", "definition_version"))
        assert original["target"]["execution_binding"]["judgment_version"] is None
    assert document(binding["original_target_versions"])[1] == binding["target_set_sha256"]


def acceptance(port, commands, state, publication, label, out, *, receiving_state=None):
    feedback = publication["feedback"]
    clock = feedback["available_at"]
    run = publication["history"]["run"]
    run_id = run["source_run_id"]
    state_hashes = {name: hash_file(state/name) for name in DBS}
    before = portal_at(port, run_id, wait_before(clock))
    exact = portal_at(port, run_id, clock)
    assert before["status"] == "not_yet_available" and "feedback" not in before
    assert exact["feedback"] == feedback and exact["run"] == run
    assert exact["report"] == publication["history"]["performance"]
    # The initial control tests read the actual protected state. HTTP uses its byte-identical copy.
    receiver_state = state if receiving_state is None else receiving_state
    early = commands.source("inspect", receiver_state, run_id, wait_before(clock), expected=2)
    assert early == {"status": "REJECTED", "reason": "FEEDBACK_NOT_YET_AVAILABLE"}
    assert commands.source("inspect", receiver_state, run_id, clock)["status"] == "AVAILABLE"
    binding = commands.source("inspect", receiver_state, run_id, clock)
    assert all(binding[key] == run[key] for key in ("source_run_id", "event_upper_seq", "source_ledger_id",
                                                  "source_book_sha256", "strategy_id", "policy_id"))
    assert binding["report_id"] == feedback["report_id"] and binding["feedback_id"] == feedback["feedback_id"]
    assert binding["feedback_available_at"] == clock
    original_targets(binding, publication["history"]["original_ledger"])
    reception = {}
    for consumer in RECIPIENTS:
        rows = count_rows(commands.db).get("feedback_receipt", 0)
        denied = commands.receive(receiver_state, binding, consumer, wait_before(clock), expected=2)
        assert denied == early and count_rows(commands.db).get("feedback_receipt", 0) == rows
        receipt = commands.receive(receiver_state, binding, consumer, clock)
        assert receipt["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and receipt["consumer"] == consumer
        assert all(receipt[key] == binding[key] for key in (*FIELDS, "source_run_id", "event_upper_seq"))
        assert receipt["original_target_versions"] == binding["original_target_versions"]
        assert receipt["originating_judgment_card_id"] is None and receipt["hypothesis_assessment"] == "not_evaluated"
        assert receipt["research_attachment"] == (
            "unlinked_strategy_observation" if consumer == "01" else "frozen_02_target_set")
        assert {receipt[field] for field in ("decision_effect", "score_effect", "target_effect", "training_use")} == {"none"}
        assert instant(receipt["received_at"]) > instant(receipt["replayed_as_of"]) == instant(clock)
        assert count_rows(commands.db) == {"feedback_receipt": rows + 1}
        reception[consumer] = receipt
        write(out/f"receipt_{label}_{consumer}.json", receipt)
    assert state_hashes == {name: hash_file(state/name) for name in DBS}
    return {"source_binding": binding, "http_early": before, "http_exact": exact, "receipts": reception,
            "source_sqlite_sha256": state_hashes, "early_receiver_result": early}


def verify(out):
    assert out.is_relative_to(HERE) and not out.exists()
    out.mkdir(parents=True)
    ctrl = load(CONTROL/"verification.json")
    assert ctrl["status"] == "PASS"
    original_publications = {label: load(CONTROL/f"{label}_report.json") for label in ctrl["runs"]}
    archived = CONTROL/"state"
    tracked = {CONTROL/"verification.json", *[CONTROL/f"{label}_report.json" for label in ctrl["runs"]],
               *[archived/name for name in DBS], archived/"opportunities.sqlite3", OLD_CARD, OLD_SNAPSHOT,
               Path(real_handoff.__file__), Path(admitted.__file__), Path(replay.__file__), Path(replay.engine.__file__),
               PORTAL/"serve.py", PORTAL/"domains/historical_performance/admitted_routes.py",
               PORTAL/"domains/user_config/store.py", PORTAL/"domains/user_config/routes.py", replay.CATALOG,
               LANES/"selection/selection.py", *TARGETS.glob("*.json"), HERE.parent/"performance.py",
               HERE.parent/"history.py"}
    for entry in load(replay.CATALOG)["packets"].values():
        tracked.update(PROJECT/entry[key]["path"] for key in ("packet", "controller_history_receipt"))
    inputs = {str(path): hash_file(path) for path in sorted(tracked)}
    original_01 = unchanged_01()

    state = out/"managed-state"
    state.mkdir()
    for name in DBS:
        assert not (archived/(name + "-wal")).exists() and not (archived/(name + "-journal")).exists()
        copyfile(archived/name, state/name)
        assert hash_file(archived/name) == hash_file(state/name)
    commands = Commands(out/"feedback_receipts.sqlite3")
    checked, failures = {}, {}
    with app(state, commands.records) as port:
        for label, publication in original_publications.items():
            bind = publication["history"]["run"]
            expected = ctrl["runs"][label]
            assert all(bind[key] == expected[key] for key in ("source_run_id", "policy_id", "event_upper_seq"))
            checked[label] = acceptance(port, commands, state, publication, label, out, receiving_state=archived)

        baseline = checked["Mom12m"]["source_binding"]
        other = checked["AssetGrowth"]["source_binding"]
        config = Config(port)
        policy = config.publish(budget="1250.00")
        assert policy["config_id"] not in {baseline["policy_id"], other["policy_id"]}
        origin = original_publications["Mom12m"]["history"]["run"]["research_packet"]
        packet = load(replay.CATALOG)["packets"][origin["packet_sha256"]]["packet"]
        start = commands.module("user_config.replay", "--policy-db", str(state/"policies.sqlite3"), "start",
                                "--packet", str(PROJECT/packet["path"]), "--packet-sha256", packet["sha256"],
                                "--policy-scope", "value", "--capital", "1150.00")
        assert start["status"] == "accepted" and not start["replayed"]
        new_run = start["admission"]["run_id"]
        assert new_run not in {baseline["source_run_id"], other["source_run_id"]}
        assert start["admission"]["policy_id"] == policy["config_id"]
        assert commands.source("inspect", state, new_run, replay.now().isoformat(), expected=2)["reason"] == "ADMITTED_HISTORY_UNKNOWN"
        before_publishing = commands.module("user_config.replay", "--policy-db", str(state/"policies.sqlite3"),
                                            "read", "--run-id", new_run)
        upper = before_publishing["book"]["events"][-1]["event_upper_seq"]
        assert before_publishing["book"]["config"]["starting_cash"] == "1150.00"
        new = commands.module("historical_performance.admitted", "--state-dir", str(state), "publish",
                              "--source-run-id", new_run, "--event-upper-seq", str(upper),
                              "--experiment-id", baseline["strategy_id"], "--policy-scope", "value")
        assert new["status"] == "published" and new["history"]["original_ledger"] == before_publishing["book"]
        assert new["feedback"]["report_id"] not in {baseline["report_id"], other["report_id"]}
        assert new["history"]["performance"]["opening_nav"] == "1150.00"
        assert new["history"]["performance"]["closing_nav"] != original_publications["Mom12m"]["history"]["performance"]["closing_nav"]
        write(out/"new_03_admission_and_book.json", before_publishing)
        write(out/"new_04_portal_publication.json", new)
        checked["Mom12m_new_policy"] = acceptance(port, commands, state, new, "Mom12m_new_policy", out)
        dynamic = checked["Mom12m_new_policy"]["source_binding"]
        assert dynamic["target_set_sha256"] == baseline["target_set_sha256"]
        assert dynamic["source_book_sha256"] != baseline["source_book_sha256"]
        cutoff = dynamic["feedback_available_at"]
        failures["run_before_published"] = {"reason": "ADMITTED_HISTORY_UNKNOWN"}

        before = count_rows(commands.db)
        original_card_id = original_01["card"]["card_id"]
        reversed_targets = document(list(reversed(dynamic["original_target_versions"])))[1]
        assert reversed_targets != dynamic["target_set_sha256"]
        for consumer in RECIPIENTS:
            tests = (
                ("strategy_id", other["strategy_id"], "FEEDBACK_STRATEGY_MISMATCH"),
                ("report_id", baseline["report_id"], "FEEDBACK_REPORT_VERSION_MISMATCH"),
                ("policy_id", baseline["policy_id"], "FEEDBACK_POLICY_VERSION_MISMATCH"),
                ("target_set_sha256", reversed_targets, "FEEDBACK_02_TARGET_VERSION_MISMATCH"),
                ("card_id", original_card_id, "NO_ORIGINATING_01_JUDGMENT"),
            )
            for field, value, reason in tests:
                result = commands.receive(state, dynamic, consumer, cutoff, expected=2, **{field:value})
                assert result == {"status": "REJECTED", "reason": reason}
                failures[f"{consumer}/{field}"] = result
        assert count_rows(commands.db) == before

        mixed = out/"mismatched-store"
        mixed.mkdir()
        copyfile(state/"admitted_history.sqlite3", mixed/"admitted_history.sqlite3")
        copyfile(archived/"policies.sqlite3", mixed/"policies.sqlite3")
        mixed_report = admitted.AdmittedHistory(admitted.history_path(mixed)).view(new_run, cutoff)
        assert mixed_report == checked["Mom12m_new_policy"]["http_exact"]
        denied = commands.receive(mixed, dynamic, "02", cutoff, expected=2)
        assert denied == {"status": "REJECTED", "reason": "ADMITTED_RUN_UNKNOWN"}
        failures["published_report_without_matching_03"] = denied

        policy_withdrawal = config.withdraw(policy)
        assert config.effective()[1]["status"] == "withdrawn"
        assert count_rows(commands.db) == before

    with app(state, commands.records) as port:
        for label, case in checked.items():
            binding, receipts = case["source_binding"], case["receipts"]
            clock, run_id = binding["feedback_available_at"], binding["source_run_id"]
            assert portal_at(port, run_id, wait_before(clock)) == case["http_early"]
            assert portal_at(port, run_id, clock) == case["http_exact"]
            for consumer, receipt in receipts.items():
                assert commands.run(commands.lane + ["read", "--receipt-id", receipt["receipt_id"]]) == receipt
                assert commands.receive(state, binding, consumer, replay.now().isoformat()) == receipt
                assert commands.receive(state, binding, consumer, wait_before(clock), expected=2) == case["early_receiver_result"]

    assert unchanged_01() == original_01
    assert all(hash_file(Path(path)) == value for path, value in inputs.items())
    assert count_rows(commands.db) == {"feedback_receipt": 6}
    with closing(sqlite3.connect(commands.db.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert dict(db.execute("SELECT owner, COUNT(*) FROM portal_records GROUP BY owner")) == {"01": 3, "02": 3}
    assert count_rows(state/"admitted_history.sqlite3") == {"config": 3, "publication": 3, "report": 3, "run": 3}
    result = {"status": "PASS", "verified_at_melbourne": replay.now().astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
              "direct_original_managed_state": str(archived), "verification_runs": checked,
              "source_hashes_before_and_after": inputs, "denials": failures, "actual_new_config_withdrawal": policy_withdrawal,
              "original_01_decision_readback_identical": True, "original_02_ordered_targets_verified": True,
              "canonical_http_after_restart": True, "receipt_count": 6, "receipt_database_integrity": "ok",
              "commands": commands.records, "child_exit_counts": dict(Counter(row["exit_code"] for row in commands.records))}
    write(out/"verification.json", result)
    print(json.dumps({"status":"PASS","verified":list(checked),"receipt_count":6,
                      "new_run_id":new_run,"new_book_nav":new["history"]["performance"]["closing_nav"],
                      "child_exit_counts":result["child_exit_counts"],"verification":str(out/"verification.json")},
                     ensure_ascii=False))


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
