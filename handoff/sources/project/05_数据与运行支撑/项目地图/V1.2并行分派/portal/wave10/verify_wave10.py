"""Verify historical feedback with the canonical Portal, native 01/02, and reopened receipts."""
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

from feedback_intake import (HERE, LANES, PORTAL, PROJECT, RECIPIENTS, TARGETS, WAVE9, ReceiptStore,
                             instant, load_source, replay, wave9_index)
from domains.historical_performance.admitted import API
from selection import build_candidates

RESEARCH = LANES / "research"
sys.path[:0] = [str(RESEARCH), str(HERE.parent / "wave6")]
import real_handoff
import receive_research_annotation
from verify_wave6 import app, write


NATIVE_CASES = (
    ("01_value_initial.json", "05_initial.json", None, "02_value_initial.json"),
    ("01_value_withdraw.json", "05_preliminary.json", "01_value_initial.json", "02_value_withdraw.json"),
    ("01_short_preliminary.json", "05_preliminary.json", None, None),
    ("01_short_final.json", "05_final.json", "01_short_preliminary.json", "02_short_final.json"),
)
RESEARCH_RUN = RESEARCH / "moderator_verify_001"
OPTIONS = {
    "strategy_id": "FEEDBACK_STRATEGY_MISMATCH",
    "report_id": "FEEDBACK_REPORT_VERSION_MISMATCH",
    "policy_id": "FEEDBACK_POLICY_VERSION_MISMATCH",
    "target_set_sha256": "FEEDBACK_02_TARGET_VERSION_MISMATCH",
}


def read(path):
    return json.loads(path.read_bytes())


def hash_file(path):
    return sha256(path.read_bytes()).hexdigest()


def native_decisions():
    observed_01, observed_02 = {}, {}
    for name, source_name, previous_name, receipt_name in NATIVE_CASES:
        original = read(RESEARCH_RUN / name)
        card = original["card"]
        snapshot = read(RESEARCH_RUN / source_name)
        previous = read(RESEARCH_RUN / previous_name)["card"] if previous_name else None
        previous_id = previous["card_id"] if previous else None
        judged = real_handoff.judge(snapshot, card["snapshot_sha256"], card["path"], previous, previous_id)
        assert judged == original
        observed_01[name] = judged
        if receipt_name:
            native_02 = read(RESEARCH_RUN / receipt_name)
            receipt = receive_research_annotation.receive(
                judged, snapshot, card["card_id"], as_of=native_02["as_of"], previous=previous, previous_id=previous_id)
            assert receipt == native_02 and receipt["target_status"] == "NO_TARGET" and not receipt["score_rows"]
            observed_02[receipt_name] = receipt

    built = {}
    generated = build_candidates()
    assert len(generated) == 6
    for receipt, target in generated:
        file = f"{receipt['factor_id']}-{receipt['period_id']}.json"
        assert target == read(TARGETS / file)
        built[file] = target
    assert [receipt for receipt, _ in generated] == read(TARGETS / "receipts.json")
    return {"01_actual_judgment": observed_01, "02_actual_annotation": observed_02, "02_actual_selection": built}


def portal_at(port, run_id, at):
    url = f"http://127.0.0.1:{port}{API}/{run_id}?{urlencode({'decision_at':at})}"
    with urlopen(url, timeout=8) as r:
        assert r.status == 200
        return json.load(r)


class Cli:
    def __init__(self, db):
        self.db = db
        self.commands = []
        self.base = [sys.executable, "-B", str(HERE / "feedback_intake.py"), "--receipt-db", str(db)]

    def run(self, *arguments, expected=0):
        cmd = self.base + list(arguments)
        proc = subprocess.run(cmd, capture_output=True, text=True, cwd=PROJECT, timeout=14)
        self.commands.append({"command": cmd, "cwd": str(PROJECT), "exit_code": proc.returncode, "stderr": proc.stderr})
        assert proc.returncode == expected, (cmd, proc.stdout, proc.stderr)
        return json.loads(proc.stdout)

    def receive(self, source, consumer, cutoff, *, expected=0, **substitutions):
        args = {"consumer": consumer, "as_of": cutoff, **{key: source.binding[key] for key in OPTIONS},
                "source_run_id": source.binding["source_run_id"], **substitutions}
        cmd = [value for key, item in args.items() for value in ("--" + key.replace("_", "-"), item)]
        return self.run("receive", *cmd, expected=expected)


def database_rows(path):
    if not path.exists():
        return {}
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return dict(db.execute("SELECT kind, count(*) FROM portal_records GROUP BY kind"))


def verify(out):
    assert out.is_relative_to(HERE) and not out.exists()
    out.mkdir(parents=True)
    result, store_refs = wave9_index()
    state = out / "portal_state"
    state.mkdir()
    for name in ("admitted_history.sqlite3", "policies.sqlite3"):
        copyfile(PROJECT / store_refs[name]["path"], state / name)

    source_files = {WAVE9 / "RESULT.json", replay.CATALOG, Path(replay.__file__), Path(replay.engine.__file__),
                    PORTAL / "serve.py", PORTAL / "domains/historical_performance/admitted.py",
                    PORTAL / "domains/historical_performance/admitted_routes.py",
                    Path(real_handoff.__file__), Path(receive_research_annotation.__file__),
                    LANES / "selection/selection.py", LANES / "selection/policy.json",
                    HERE.parent / "history.py", HERE.parent / "performance.py",
                    *(PROJECT / ref["path"] for ref in store_refs.values()),
                    *TARGETS.glob("*.json")}
    source_files.update(RESEARCH_RUN / name for row in NATIVE_CASES for name in row if name is not None)
    before_hashes = {str(p): hash_file(p) for p in sorted(source_files)}
    original = native_decisions()
    write(out / "native_decisions_before.json", original)
    cli = Cli(out / "feedback_receipts.sqlite3")
    sources = {label: load_source(run["source_run_id"])
               for label, run in result["business_evidence"]["report_bindings"].items()}
    early_http, exact_http, receipt_rows, denies = {}, {}, {}, {}
    with app(state, cli.commands) as port:
        for label, source in sources.items():
            clock = source.feedback["available_at"]
            early = (instant(clock) - timedelta(microseconds=1)).isoformat()
            run_id = source.binding["source_run_id"]
            early_http[label] = portal_at(port, run_id, early)
            exact_http[label] = portal_at(port, run_id, clock)
            assert early_http[label]["status"] == "not_yet_available" and "report" not in early_http[label]
            assert exact_http[label]["report"] == source.report and exact_http[label]["feedback"] == source.feedback
            for consumer in RECIPIENTS:
                case = f"{consumer}/{label}"
                early_result = cli.receive(source, consumer, early, expected=2)
                assert early_result == {"status": "REJECTED", "reason": "FEEDBACK_NOT_YET_AVAILABLE"}
                denies[case] = {"one_microsecond_early": early_result}

        assert not cli.db.exists()
        for label, source in sources.items():
            other = next(s for name, s in sources.items() if name != label)
            clock = source.feedback["available_at"]
            for consumer in RECIPIENTS:
                case = f"{consumer}/{label}"
                before = database_rows(cli.db)
                for field, reason in OPTIONS.items():
                    refused = cli.receive(source, consumer, clock, expected=2, **{field:other.binding[field]})
                    assert refused == {"status": "REJECTED", "reason": reason}
                    denies[case][field] = refused
                unrelated_card = original["01_actual_judgment"]["01_value_initial.json"]["card"]["card_id"]
                refused = cli.receive(source, consumer, clock, expected=2, card_id=unrelated_card)
                assert refused["reason"] == "NO_ORIGINATING_01_JUDGMENT"
                denies[case]["unrelated_01_card"] = refused
                assert database_rows(cli.db) == before

                accepted = cli.receive(source, consumer, clock)
                assert accepted["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and accepted["consumer"] == consumer
                assert accepted["replayed_as_of"] == accepted["feedback_available_at"] == clock
                assert instant(accepted["received_at"]) > instant(clock)
                assert accepted["original_target_versions"] == source.targets and len(source.targets) == 3
                assert accepted["report_id"] == source.report["report_id"] and accepted["event_upper_seq"] == 7
                assert accepted["originating_judgment_card_id"] is None and accepted["hypothesis_assessment"] == "not_evaluated"
                assert all(accepted[key] == "none" for key in ("decision_effect", "score_effect", "target_effect", "training_use"))
                assert accepted["research_attachment"] == (
                    "unlinked_strategy_observation" if consumer == "01" else "frozen_02_target_set")
                assert cli.receive(source, consumer, clock) == accepted
                assert database_rows(cli.db) == {"feedback_receipt": before.get("feedback_receipt", 0) + 1}
                write(out / f"receipt_{consumer}_{label}.json", accepted)
                receipt_rows[case] = accepted

    with app(state, cli.commands) as port:
        for label, source in sources.items():
            clock = source.feedback["available_at"]
            early = (instant(clock) - timedelta(microseconds=1)).isoformat()
            assert portal_at(port, source.binding["source_run_id"], early) == early_http[label]
            assert portal_at(port, source.binding["source_run_id"], clock) == exact_http[label]
            for consumer in RECIPIENTS:
                case = f"{consumer}/{label}"
                saved = receipt_rows[case]
                assert cli.run("read", "--receipt-id", saved["receipt_id"]) == saved
                assert ReceiptStore(cli.db).get_receipt(saved["receipt_id"]) == saved
                assert cli.receive(source, consumer, early, expected=2) == denies[case]["one_microsecond_early"]
                assert cli.receive(source, consumer, replay.now().isoformat()) == saved

    after = native_decisions()
    assert after == original
    write(out / "native_decisions_after.json", after)
    assert (out / "native_decisions_after.json").read_bytes() == (out / "native_decisions_before.json").read_bytes()
    assert before_hashes == {str(p): hash_file(p) for p in sorted(source_files)}
    assert all(hash_file(state / name) == store_refs[name]["sha256"]
               for name in ("admitted_history.sqlite3", "policies.sqlite3"))
    assert database_rows(cli.db) == {"feedback_receipt": 4}
    with closing(sqlite3.connect(cli.db.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert dict(db.execute(
            "SELECT owner, COUNT(*) FROM portal_records GROUP BY owner")) == {"01": 2, "02": 2}
    verified = {"status": "PASS",
                "verified_at_melbourne": replay.now().astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
                "canonical_http": {label: {"before": early_http[label], "exact": exact_http[label]}
                                   for label in sources},
                "received": receipt_rows, "denials": denies, "unchanged": {"01_judgment_cards": 4,
                    "02_research_annotation_receipts": 3, "02_native_target_sets": 6, "decision_readback_byte_identical": True},
                "sqlite_integrity": "ok", "sqlite_rows": database_rows(cli.db), "after_process_restart": True,
                "source_hashes_before_and_after": before_hashes, "commands": cli.commands,
                "child_exit_counts": dict(Counter(row["exit_code"] for row in cli.commands))}
    write(out / "verification.json", verified)
    print(json.dumps({"status": "PASS", "receipts": len(receipt_rows), "native": verified["unchanged"],
                      "child_exit_counts": verified["child_exit_counts"], "verification": str(out / "verification.json")},
                     ensure_ascii=False))


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
