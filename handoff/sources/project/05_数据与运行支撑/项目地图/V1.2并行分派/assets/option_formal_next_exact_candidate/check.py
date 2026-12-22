"""Read exact October SPX custody and run the original admission gates on private copies."""
from contextlib import closing
import csv
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ROOT = LANES.parents[2]
PORTAL = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
WAVE8 = HERE.parent / "wave8"
CONTROL = LANES.parent / "V1.2中控联调/portal_canonical_acceptance/admitted_history_readback_v2/state"
INSTRUMENT = "OSI:SPX   231020P04490000"
sys.path.insert(0, str(PORTAL))

from domains.historical_performance import admitted
from domains.user_config import option_research, replay
from historical_cash_option import TARGET_SCHEMA


FILES = {
    "policy_db": LOCAL / "policies.sqlite3",
    "opportunity_db": LOCAL / "opportunities.sqlite3",
    "quote_db": LOCAL / "data_support/quote_batches.sqlite3",
    "equity_control_db": CONTROL / "policies.sqlite3",
    "registry": option_research.CATALOG,
    "equity_registry": replay.CATALOG,
    "october_packet": WAVE8 / "fixture/evidence.json",
    "october_target": WAVE8 / "fixture/target.json",
    "october_source_audit": WAVE8 / "fixture/source_audit.json",
    "october_source_registry": PORTAL / "domains/historical_performance/asset_research_spx_oct.json",
    "october_book": WAVE8 / "moderator_canonical_series/oct_reopen_after_delivery.json",
    "official_set_csv": LANES / "research/wave4/sources/SET_History.csv",
    "native_03_gate": Path(option_research.__file__),
    "native_03_replay": Path(replay.__file__),
    "native_04_gate": Path(admitted.__file__),
    "native_03_target_and_clock": replay.NATIVE / "historical_cash_option.py",
}


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def db_read(path):
    for suffix in ("-wal", "-journal"):
        if path.with_name(path.name + suffix).exists():
            raise RuntimeError(f"SQLite snapshot has sidecar: {path}")
    return closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True))


def policy_at(path, scope, cut):
    store = replay.shared_store(path)
    with db_read(path) as db:
        replay.verify_namespace(store, db)
        rows = store.scope_records(db, scope)
        state = store.state_for(rows, scope, cut)
        try:
            row = replay.effective(store, db, scope, cut)
        except replay.Rejected as error:
            return {"effective": None, "native_reason": error.code, "native_evidence": error.evidence,
                    "versions_visible": len(state["versions"]), "versions_total": len(rows)}
        return {"effective": row["config_id"], "strategy_id": row["strategy_id"],
                "versions_visible": len(state["versions"]), "versions_total": len(rows)}


def current_state(cuts):
    with db_read(FILES["opportunity_db"]) as db:
        opportunities = dict(db.execute("SELECT scope,count(*) FROM opportunity_version GROUP BY scope"))
        exact_opportunities = db.execute("SELECT count(*) FROM opportunity_version WHERE instr(body,?)>0",
                                         (INSTRUMENT,)).fetchone()[0]
    with db_read(FILES["quote_db"]) as db:
        batches = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
        exact_quotes = db.execute("SELECT count(*) FROM portal_records WHERE instr(body,?)>0",
                                  (INSTRUMENT,)).fetchone()[0]
    with db_read(FILES["policy_db"]) as db:
        kinds = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
        present = {name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        admissions = (db.execute("SELECT count(*) FROM replay_admissions").fetchone()[0]
                      if "replay_admissions" in present else 0)
    return {"policy_records": kinds, "cash_option_effectiveness": {
                label: {"at": cut, **policy_at(FILES["policy_db"], "cash_option", cut)}
                for label, cut in cuts.items()},
            "05_intake_by_kind": batches, "05_exact_option_contract_records": exact_quotes,
            "opportunities_by_scope": opportunities, "exact_option_opportunity_records": exact_opportunities,
            "03_formal_admissions": admissions}


def native_call(module, arguments, private, expected):
    cmd = [sys.executable, "-B", "-m", module, *map(str, arguments)]
    result = subprocess.run(cmd, cwd=PORTAL, capture_output=True, text=True, timeout=35)
    body = json.loads(result.stdout)
    if result.returncode != 2 or body.get("reason") != expected or result.stderr:
        raise RuntimeError((result.returncode, body, result.stderr))
    return {"module": module, "arguments": [str(arg).replace(str(private), "<private>").replace(str(ROOT), "<project>")
                                             for arg in arguments], "exit": result.returncode, **body}


def probes(book, registered):
    control_source = FILES["equity_control_db"]
    with db_read(control_source) as original:
        control_id, control_body = original.execute(
            "SELECT run_id,body FROM replay_admissions WHERE json_extract(body,'$.strategy')='value'").fetchone()
        control_upper = original.execute("SELECT max(seq) FROM portfolio_events WHERE run_id=?", (control_id,)).fetchone()[0]
    control = json.loads(control_body)
    provenance = control["research_packet"]
    equity_catalog = read(FILES["equity_registry"])["packets"]
    control_packet = ROOT / equity_catalog[provenance["packet_sha256"]]["packet"]["path"]
    if digest(control_packet) != provenance["packet_sha256"]:
        raise RuntimeError("Stored equity comparator packet changed")
    with TemporaryDirectory(prefix="native-refusals-", dir=HERE) as tmp:
        private = Path(tmp)
        exact = private / "exact"
        comparator = private / "comparator"
        exact.mkdir()
        comparator.mkdir()
        db = exact / "policies.sqlite3"
        control_db = comparator / db.name
        shutil.copyfile(FILES["policy_db"], db)
        shutil.copyfile(control_source, control_db)
        before = {p: digest(p) for p in (db, control_db)}
        october = FILES["october_packet"]
        m03, m04 = "domains.user_config.replay", "domains.historical_performance.admitted"
        g03 = ["--policy-db", db, "start", "--policy-scope", "cash_option", "--packet"]
        actual = native_call(m03, [*g03, october, "--packet-sha256", digest(october)],
                             private, "OPTION_HISTORICAL_PACKET_NOT_APPROVED")
        scope_denial = native_call(m03, [*g03, control_packet, "--packet-sha256", digest(control_packet)],
                                   private, "OPTION_HISTORICAL_PACKET_NOT_APPROVED")
        experiment = book["config"]["policy"]["strategy_id"]
        source_run_id = book["run_id"]
        upper = registered["event_upper_seq"]
        read_03 = native_call(m03, ["--policy-db", db, "read", "--run-id", source_run_id],
                              private, "INPUT_OR_NATIVE_ERROR")
        if read_03["evidence"].get("error") != "no such table: replay_admissions":
            raise RuntimeError("Unexpected error reading pre-admission 03 state")
        read_03_initialized = native_call(m03, ["--policy-db", control_db, "read", "--run-id", source_run_id],
                                          private, "ADMITTED_RUN_UNKNOWN")
        g04 = ["publish", "--source-run-id", source_run_id, "--event-upper-seq", upper,
               "--experiment-id", experiment, "--policy-scope", "cash_option"]
        actual_04 = native_call(m04, ["--state-dir", exact, *g04], private, "ADMITTED_RUN_UNKNOWN")
        wrong_04 = native_call(m04, ["--state-dir", comparator, "publish", "--source-run-id", control_id,
                                    "--event-upper-seq", control_upper,
                                    "--experiment-id", provenance["historical_experiment_id"],
                                    "--policy-scope", "cash_option"], private, "OPTION_ADMISSION_ASSET_SCOPE_MISMATCH")
        source = admitted.load_source(control_db, control_id, control_upper, provenance["historical_experiment_id"], "value")
        if any(digest(p) != before[p] for p in before) or list(exact.iterdir()) != [db] or list(comparator.iterdir()) != [control_db]:
            raise RuntimeError("Private refusal changed persisted SQLite state")
    return {"October_03_packet": actual, "October_03_formal_read": read_03,
            "October_03_formal_read_with_existing_admission_table": read_03_initialized,
            "October_04_formal_publish": actual_04,
            "equity_receipt_sent_to_03_option_scope": scope_denial, "equity_receipt_sent_to_04_option_scope": wrong_04,
            "equity_04_original_scope_readback": {"book_id": source.binding["source_run_id"],
                                                 "policy_scope": source.binding["policy_scope"],
                                                 "event_upper_seq": source.binding["event_upper_seq"],
                                                 "scope_note": "existing canonical acceptance fixture comparator"},
            "private_sqlite_changed": False}


def main():
    refs = {k: {"path": str(p.relative_to(ROOT)), "sha256": digest(p)} for k, p in FILES.items()}
    packet = read(FILES["october_packet"])["cases"]["spx_oct_put"]
    envelope = read(FILES["october_target"])
    target = envelope["target"]
    registered = read(FILES["october_source_registry"])["sources"]["spx-20231020-put"]
    book = read(FILES["october_book"])
    final = book["events"][-1]
    with FILES["official_set_csv"].open(newline="") as f:
        values = [row["SET"] for row in csv.DictReader(f) if row["DATE"] == "10/20/2023"]
    if not (packet["instrument_id"] == target["instrument_id"] == registered["instrument_id"] == INSTRUMENT
            and registered["book"]["sha256"] == refs["october_book"]["sha256"]
            and final["ledger_id"] == registered["source_ledger_id"] and final["event_upper_seq"] == registered["event_upper_seq"]
            and values == [packet["cash_settlement_reference"]["value"]]):
        raise RuntimeError("October identity or original SET/book relation changed")
    cuts = {"target_decision": target["decision_at"], "observed_quote": packet["quote"]["observed_at_utc"],
            "research_expiry": book["config"]["reference_cuts_utc"]["expiry"],
            "research_cash_checkpoint": final["as_of"], "current_read": datetime.now(timezone.utc).isoformat()}
    state = current_state(cuts)
    checked = probes(book, registered)
    if any(digest(p) != refs[k]["sha256"] for k, p in FILES.items()):
        raise RuntimeError("Bound original inputs changed during inspection")
    registry = read(FILES["registry"])["packets"]
    out = {"status": "HELD_OCTOBER_SPX_FORMAL_EVIDENCE_AND_AUTHORITY",
           "instrument": INSTRUMENT, "source": refs, "approved_cash_option_registry_rows": len(registry),
           "policy_and_input_custody": state, "native_probes": checked,
           "contract_source": {"quote": packet["quote"], "settlement": packet["cash_settlement_reference"],
                               "archive_scope": read(FILES["october_source_audit"])["public_demo_scope"],
                               "target_observed_schema": target["schema_version"], "target_native_required_schema": TARGET_SCHEMA,
                               "target_observed_publisher": target["publisher"], "target_id": envelope["target_id"],
                               "research_source_run_id": book["run_id"], "research_ledger_id": final["ledger_id"],
                               "research_formal_admission": book["formal_admission"],
                               "research_historical_intake_at": book["actual_historical_intake_at_utc"],
                               "research_account_evidence": final["native_evidence"]},
           "formal_adaptation_requires": [
               "Contract terms sealed for exact OSI, with source availability and original receipt by decision",
               "Original 02 long whole-contract target, account, policy binding, premium limit, and receipt before modeled execution",
               "Purpose-licensed executable same-series bid/ask record and sizes, quote validity, source availability and project receipt by modeled execution",
               "Cboe standard-AM SET event with first source availability and matching actual project receipt before recognition",
               "Documented model cash-value schedule and project intake by modeled booking, separate from actual account cash credit",
               "Controller review, exact native user authority for packet/evidence/policy/capital/time, and active cash_option policy at admission",
               "Original 03 formal admission/book and matching 04 original publication and feedback receipts"],
           "actual_account_settlement_if_claimed_requires":
               "Same account and exact contract position/execution, cash credit reference, amount, currency, value day and actual booking timestamp"}
    print(json.dumps(out, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
