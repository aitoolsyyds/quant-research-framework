"""Verify the actual Dec 8 market data and an explicitly isolated original paper close."""
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
PORTAL, ROOT = HERE.parent, HERE.parents[4]
ENGINE = ROOT / "05_数据与运行支撑/Investment_OS_2.0"
STATE = ENGINE / "local"
PUBLISHED = PORTAL / "dec08_licensed_close_retry_candidate/register-audit-002/RESULT.json"
CROSS = PORTAL / "registered_close_cross_surface_readback_candidate/run-current-002/RESULT.json"
SEED = PORTAL / "current_opening_candidate/verify_canonical_opening.py"
SEED_SHA = "daf1f180442940a3d157fdff1cc046eefeb777ce4eb02d13f92682b291e427f3"
DAY, PREVIOUS = "2026-12-08", "2026-12-07"
IDS = {"SHARADAR:198508", "SHARADAR:199233"}
sys.path.insert(0, str(ENGINE))
from domains.user_config import managed_close as native, managed_opening as opening
from domains.user_config.store import REQUIRED, STRATEGIES, SimulationPolicies
from domains.historical_performance import managed_batch_close as batch, managed_close as reports, managed_close_once
from domains.data_support import close_batches
from performance import instant, timestamp


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def pin(path):
    body = path.read_bytes()
    return {"path": str(path), "bytes": len(body), "sha256": sha256(body).hexdigest()}


def source():
    check(pin(SEED)["sha256"] == SEED_SHA, "ORIGINAL_ISOLATED_FIXTURE_SOURCE_DRIFT")
    spec = importlib.util.spec_from_file_location("_dec08_exact_authority_control", SEED)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read(path):
    return json.loads(path.read_bytes())


def capture_command(module, *args):
    invocation = [sys.executable, "-B", "-m", module, *map(str, args)]
    result = subprocess.run(invocation, cwd=ENGINE, text=True, capture_output=True, timeout=25, check=False)
    return {"argv": invocation, "exit": result.returncode, "reply": json.loads(result.stdout)}


def guard(private):
    def audit(event, args):
        if event in ("socket.bind", "socket.connect"):
            check(args[1][0] == "127.0.0.1", "LOCAL_HTTP_ONLY")
        if event == "sqlite3.connect":
            path = str(args[0])
            if not path.endswith("?mode=ro") and not path.endswith("?mode=ro&immutable=1"):
                # Python SQLite does not emit separate write audit events.
                path = path.removeprefix("file:").split("?")[0]
                from urllib.parse import unquote
                check(Path(unquote(path)).resolve().is_relative_to(private), "PRIVATE_SQLITE_ONLY")
        if event == "open" and not isinstance(args[0], int):
            flags = args[2] or 0
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                check(Path(os.fsdecode(args[0])).resolve().is_relative_to(private), "PRIVATE_FILE_WRITE_ONLY")
    return audit


def official_probe(folder, quote, closes):
    registry = native.registry()
    policy_file = STATE / "policies.sqlite3"
    check(not any(policy_file.with_name(policy_file.name + suffix).exists() for suffix in ("-wal", "-shm", "-journal")),
          "NEED_STABLE_CANONICAL_POLICY_SNAPSHOT")
    with sqlite3.connect(policy_file.as_uri() + "?mode=ro&immutable=1", uri=True) as db:
        kinds = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
        tables = [name for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
    as_of = datetime.now(timezone.utc).isoformat()
    policies = {scope: {key: state[key] for key in ("effective_status",)
                        } | {"active_policy": state["effective"] is not None, "versions": len(state["versions"])}
                for scope in STRATEGIES for state in [SimulationPolicies(policy_file).state(scope, as_of)]}
    check(not registry["runs"] and not any(policy["active_policy"] for policy in policies.values()),
          "APPROVED_RUN_OR_EFFECTIVE_POLICY_NOW_REQUIRES_REAL_SCOPED_READBACK")
    history = read(ENGINE / "domains/user_config/research_packets.json")
    prior_close_approval = read(ENGINE / "domains/historical_performance/managed_close_sources.json")
    quote_id = close_batches.authority()["source_id"]
    picks = [("current_dec08_valuation_ID", note["mark_sha256"], "valuation_only")
             for note in quote["provenance"].values()]
    picks += [(name, spec["source_run_id"], history["scope"]) for name, spec in history["packets"].items()]
    picks += [(name, spec["run_id"], spec["scope"]) for name, spec in prior_close_approval["historical_controls"].items()]
    shutil.copyfile(policy_file, folder / "formal-policy.sqlite")
    private = folder / "unadmitted"
    private.mkdir()
    shutil.copyfile(policy_file, private / "policies.sqlite3")
    rejections = {}
    for name, run, scope in picks:
        first = capture_command("domains.user_config.managed_close", "--policy-db", private / "policies.sqlite3",
            "read", "--run-id", run, "--session", DAY, "--closed-at", closes[DAY],
            "--expected-policy-id", "unbound-current-configuration", "--expected-ledger-id", run)
        second = capture_command("domains.historical_performance.managed_close_once", "--state-dir", private,
            "--source", quote_id, "--run-id", run, "--session", DAY, "--quote-as-of", as_of)
        check(all(item["exit"] == 2 and item["reply"]["reason"] == "MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN"
                  for item in (first, second)), "UNADMITTED_EVIDENCE_CROSSED_SCOPE")
        rejections[name + "/" + run[:12]] = {"id": run, "original_scope": scope, "03": first, "04": second}
    check(set(item.name for item in private.iterdir()) == {"policies.sqlite3"}
          and pin(private / "policies.sqlite3")["sha256"] == pin(policy_file)["sha256"], "ORIGINAL_REFUSALS_WROTE_STATE")
    return {"canonical_approved_runs": 0, "canonical_04_sources": len(prior_close_approval["current_sources"]),
            "canonical_sqlite_tables": tables, "canonical_record_kinds": kinds, "policies": policies,
            "rejections_with_existing_ids": rejections, "required_policy_fields": list(REQUIRED), "opened_at": as_of}


def isolated_chain(folder, quote_cutoff, closes, seed):
    case = folder / "control"
    case.mkdir()
    with patch.object(opening, "CONTROL_DIR", HERE):
        state, plan, auth, run = seed.make_case(case, first=DAY, baseline=PREVIOUS)
        validation_case = read(plan)
        validation_case["candidate"]["config"]["scope"] = native.CURRENT
        validation_case["run_id"] = native.engine.hash_body(validation_case["candidate"])
        unapproved = seed.write(case / "read_only_unapproved_native_plan.json", validation_case)
        prepare_rejection = capture_command("domains.user_config.managed_opening", "prepare",
            "--state-dir", STATE, "--native-plan", unapproved, "--plan-sha256", pin(unapproved)["sha256"],
            "--approved-registry", opening.CANONICAL_REGISTRY, "--registry-sha256", native.REGISTRY_SHA)
        check(prepare_rejection["exit"] == 2 and prepare_rejection["reply"]["reason"] == "OPENING_NO_APPROVED_NATIVE_RUN",
              "UNAPPROVED_NATIVE_START_CROSSED_CANONICAL_REGISTRY")
        admission = seed.execute(state, plan, auth)
        control = read(auth)["runs"][run]
        source = close_batches.authority()["source_id"]
        (state / "data_support").mkdir()
        shutil.copyfile(STATE / "data_support/quote_batches.sqlite3", state / "data_support/quote_batches.sqlite3")
        readback = seed.exact_portal()
        with patch.multiple(native, REGISTRY=auth, REGISTRY_SHA=seed.pin(auth)):
            check(admission["status"] == "admitted" and seed.execute(state, plan, auth) == {
                  "status": "replayed", "receipt": admission["receipt"]}, "PRIVATE_ADMISSION_NOT_IDEMPOTENT")
            once = managed_close_once.run_once(state, run, date.fromisoformat(DAY), source, quote_cutoff, isolated=True)
            check(once["status"] == "completed", once)
            native_fs = native.finish(native.replay.shared_store(state / "policies.sqlite3"), run, DAY, closes[DAY],
                       control["policy_id"], control["opening_baseline"]["ledger_snapshot_id"], read_only=True)["receipt"]
            report = once["daily_report"]
            published = reports.read(state, run, once["strategy"], DAY, report["registered_at"])
            exact_proof = batch.prepare(state, source, run, DAY, quote_cutoff, True, native_as_of=report["registered_at"])[0]
            check(exact_proof["native_receipts"][-1] == native_fs and len(exact_proof["quote_provenance"]) == 2
                  and {row["session_date"] for row in exact_proof["quote_provenance"].values()} == {DAY, PREVIOUS}
                  and native_fs["ledger_snapshot_id"] == published["ledger_snapshot_id"] == report["ledger_snapshot_id"],
                  "PRIVATE_REAL_MARKS_DO_NOT_BIND_SAME_BOOK")
            get_scope = {"strategy": once["strategy"], "date": DAY, "managed_run": run}
            observed = []
            for _ in range(2):
                with readback.serve(state) as http:
                    before_at = (instant(report["registered_at"]) - timedelta(microseconds=1)).isoformat()
                    previous_code, previous = readback.get(http, "/api/research-close", **get_scope, period="day", reported_at=before_at)
                    first_code, first = readback.get(http, "/api/research-close", **get_scope, period="day",
                                                     reported_at=report["registered_at"])
                    week_scope = get_scope | {"date": PREVIOUS}
                    week_code, week = readback.get(http, "/api/research-close", **week_scope, period="week",
                                                   reported_at=report["registered_at"])
                check((previous_code, first_code, week_code) == (200, 200, 200)
                      and previous["reason"] == "managed_daily_report_not_visible"
                      and first["managed_close"] == published and week["managed_week"]["source_run_id"] == run,
                      ("PRIVATE_PORTAL_CLOSE_REOPEN_DIFFERS", previous_code, previous.get("reason"),
                       first_code, first.get("status"), week_code, week.get("error"), week.get("status")))
                observed.append({"statuses": [previous_code, first_code, week_code], "report": first["managed_close"]["report"]["report_id"],
                                 "as_of": report["registered_at"], "week_status": week["status"], "missing_sessions": week["missing_sessions"]})
            check(observed[0] == observed[1], "PRIVATE_PORTAL_REOPEN_STATE_DIFFERS")
    return {"scope": opening.CONTROL_SOURCE, "private_opening": admission["receipt"], "native_close": native_fs,
            "report": report, "valuation_receipts": exact_proof["quote_provenance"], "portal_reopens": observed,
            "canonical_opening_prepare_read_only_rejection": prepare_rejection,
            "orders_submitted": 0, "position_origin": "previously_verified_control_fixture", "all_real_prices_read_from_05": True}


def main(label):
    check(Path(label).name == label and label.startswith("run-"), "PRIVATE_NEW_RUN_LABEL_REQUIRED")
    folder = HERE / label
    folder.mkdir()
    sys.addaudithook(guard(folder))
    seed = source()
    original = (opening.CANONICAL_REGISTRY, STATE / "policies.sqlite3", STATE / "data_support/quote_batches.sqlite3",
                ENGINE / "domains/historical_performance/managed_close_sources.json")
    before = [pin(path) for path in original]
    closes = native.sessions(native.registry()["calendar"], include_previous=True)
    registered = read(PUBLISHED)
    at = timestamp(registered["registered_at"])
    quote = close_batches.valuation_marks(STATE / "data_support", day=DAY, as_of=at)
    sealed = close_batches.read(STATE / "data_support", at, False, batch=registered["batch_id"])
    check(sealed["proof"]["scope"] == close_batches.ACTUAL and set(quote["marks"]) == IDS
          and registered["session"] == DAY and sealed["proof"]["valuation_basis"] == "split_normalized_daily_close",
          "ACTUAL_REGISTERED_05_RECEIPT_SCOPE_DRIFT")
    official = official_probe(folder, quote, closes)
    simulation = isolated_chain(folder, at, closes, seed)
    check(before == [pin(path) for path in original], "CANONICAL_STATE_CHANGED_DURING_VALIDATION")
    summary = {"status": "DEC08_CANONICAL_QUOTE_PLUS_ISOLATED_OPENING_CLOSE_PROVED_NO_FORMAL_APPROVAL",
        "as_of": datetime.now(timezone.utc).isoformat(), "source_day": DAY,
        "native_quote_registration": {"object": pin(PUBLISHED), "actual_cross_surface": pin(CROSS), "batch_id": registered["batch_id"],
             "source_received_at": sealed["proof"]["source_received_at"], "registered_at": at, "permanent_ids": sorted(quote["marks"])},
        "official": official, "control": simulation, "canonical_before_after": before,
        "formal_writes": 0, "external_requests": 0, "new_approvals": 0, "sent": 0}
    (folder / "RESULT.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps({"status": summary["status"], "result": pin(folder / "RESULT.json"),
                      "control_report": simulation["report"]["report_id"]}, ensure_ascii=False))


if __name__ == "__main__":
    main(sys.argv[1])
