"""Inventory Tiger integration and replay only the existing, local simulated 03 interface."""
from datetime import datetime, timezone
from hashlib import file_digest
from importlib import metadata
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys

HERE = Path(__file__).resolve().parent
EXE = HERE.parent
LANES = EXE.parent
MAP = LANES.parent
PROJECT = MAP.parents[1]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
MODE_SPEC = MAP / "制作流程审查_2026-12-07/核对配置与模式样例.py"
D10 = MAP / "同步记录/2026-12-07_用户配置确认.md"
PLAN = MAP / "V1.2全流程Goal.md"
P1 = MAP / "V1.2_P2固定样例联验/local_01_02_03_receipt.json"
LEDGER = EXE / "continuous_paper.py"
MARKET = EXE / "market_fixture.json"
PAPER_ACCOUNT = "SIM-ACCOUNT"
OPENED = "2026-12-08T14:30:00Z"

sys.path[:0] = [str(EXE), str(PORTAL)]
from continuous_paper import hash_body
from domains.user_config import managed_close, store


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def body(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "sha256": file_digest(stream, "sha256").hexdigest(), "bytes": path.stat().st_size}


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, ensure_ascii=False)
        stream.write("\n")
    return pin(path)


def call(label, *argv, cwd=PROJECT, wanted=0, reason=None):
    args = [sys.executable, "-B", *map(str, argv)]
    process = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=30)
    require(process.returncode == wanted, (label, process.returncode, process.stderr, process.stdout))
    if reason is not None:
        require(reason in process.stderr or reason in process.stdout, (label, reason, process.stderr, process.stdout))
    result = json.loads(process.stdout) if process.stdout.startswith("{") else None
    return {"case": label, "argv": args, "exit": process.returncode, "reason": reason,
            "result": result, **({"stderr": process.stderr} if process.stderr else {})}


def local_inventory():
    marker = re.compile(r"\btiger(?:open|trade|.?brokers?|client|\b)|itigerup|老虎证券", re.IGNORECASE)
    code_files, hits = [], []
    for root in (PORTAL/"domains", PORTAL/"apps", PORTAL/"contracts", PORTAL/"configs", NATIVE):
        for item in sorted(root.rglob("*")):
            if item.suffix not in {".py", ".js", ".json", ".toml", ".yaml", ".yml"} or not item.is_file():
                continue
            if any(word in item.name.lower() for word in ("secret", "token", "credential", "private", "key")):
                continue
            code_files.append(item)
            if marker.search(item.read_text()):
                hits.append(str(item.relative_to(PROJECT)))
    packages = {}
    for name in ("tigeropen", "tiger-open", "tiger-openapi"):
        try:
            packages[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            packages[name] = None
    db = PORTAL/"local/policies.sqlite3"
    with sqlite3.connect(db.as_uri()+"?mode=ro", uri=True) as con:
        require(con.execute("PRAGMA quick_check").fetchall() == [("ok",)], "CANONICAL_POLICY_SQLITE_INTEGRITY")
        kinds = dict(con.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind").fetchall())
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
    permission = managed_close.registry()
    calendar = managed_close.sessions(permission["calendar"], include_previous=True)
    observed = datetime.now(timezone.utc)
    prior = max(day for day, stamp in calendar.items() if datetime.fromisoformat(stamp) <= observed)
    return {"local_policy_container": pin(db), "native_namespace": {"account": store.ACCOUNT, "mode": store.MODE,
                 "strategy_names": sorted(store.STRATEGIES), "record_kind_counts": kinds},
            "native_managed_portfolio_tables": sorted(tables.intersection({"portfolio_runs", "portfolio_events"})),
            "approved_current_runs": sum(row["source_scope"] == managed_close.CURRENT
                                         for row in permission["runs"].values()),
            "project_production_code_files_checked": len(code_files), "tiger_integration_name_matches": hits,
            "local_python_tiger_distribution": packages,
            "latest_already_closed_calendar": {"day": prior, "close_at": calendar[prior]},
            "real_tiger_config_or_receipt_found": False,
            "scope_of_negative_search": "visible project source and supported public config nouns only; no credential locations queried",
            "instructions": {"confirmed_user_D10": pin(D10), "current_goal": pin(PLAN)}}


def snapshot(database):
    if not database.exists():
        return None
    with sqlite3.connect(database.as_uri()+"?mode=ro", uri=True) as con:
        require(con.execute("PRAGMA quick_check").fetchall() == [("ok",)], "ISOLATED_SQLITE_INTEGRITY")
        execution = con.execute("SELECT count(*) FROM execution_event").fetchone()[0]
        fills = con.execute("SELECT count(*) FROM execution_event WHERE fill_id IS NOT NULL").fetchone()[0]
        aliases = con.execute("SELECT count(*) FROM replay_event").fetchone()[0]
    return {"file": pin(database), "events": execution, "fills": fills, "duplicate_transport_aliases": aliases}


def recheck(out, inventory):
    before = pin(PORTAL/"local/policies.sqlite3")
    existing_context = inventory["latest_already_closed_calendar"]
    commands = [call("original_canonical_unconfigured_read", "-m", "domains.user_config.managed_close",
                     "--policy-db", PORTAL/"local/policies.sqlite3", "read", "--run-id", "0"*64,
                     "--session", existing_context["day"], "--closed-at", existing_context["close_at"],
                     "--expected-policy-id", "UNCONFIGURED_AUDIT_ONLY", "--expected-ledger-id", "0"*64,
                     wanted=2, reason="MANAGED_CLOSE_NO_AUTHORIZED_ACTIVE_RUN", cwd=PORTAL),
                call("original_configuration_and_mode_review", MODE_SPEC)]
    archived_db = EXE / "acceptance_02/ledger.sqlite3"
    archived_history = EXE / "acceptance_02/ledger_series.json"
    archive_guard = pin(archived_db)
    source_only = call("original_preexisting_03_receipt_read_only", LEDGER, "--db", archived_db,
                       "history", "--account", PAPER_ACCOUNT)
    seen = source_only["result"]
    require(seen == body(archived_history) and pin(archived_db) == archive_guard,
            "REAL_ALREADY_CAPTURED_LOCAL_RECEIPTS_CHANGED")
    source_only["result"] = {"preexisting_native_sqlite": archive_guard, "preexisting_history_export": pin(archived_history),
                             "events": len(seen["events"]),
                             "locally_simulated_fills": sum(bool(row.get("fill")) for row in seen["events"]),
                             "exact_readback_equal": True, "real_tiger_receipt": False}
    review = commands[-1]["result"]
    commands.append(source_only)
    require(review["status"] == "SYNTHETIC_REVIEW_CHECK_ONLY" and
            review["live_unknown_and_readonly_order_profiles_rejected"] and review["unknown_fill_does_not_enter_ledger"],
            "ORIGINAL_REVIEW_MODE_SEPARATION_FAILED")

    db = out / "private_synthetic_only.sqlite3"
    seed = body(P1)
    target = seed["target"]
    require(target["target"]["scope"] == "synthetic_only" and target["target"]["account_id"] == PAPER_ACCOUNT,
            "ORIGINAL_TARGET_WOULD_NOT_BE_ISOLATED")
    target_id = target["target_id"]
    good = out / "original_fixture_target.json"
    save(good, target)
    import_arguments = ("--market", MARKET, "--market-sha256", pin(MARKET)["sha256"], "--context", "day1")

    def cli(label, *args, **kwargs):
        answer = call(label, LEDGER, "--db", db, *args, **kwargs)
        commands.append(answer)
        return answer["result"]

    def event(label, event_id, kind, when, slice_number=None, **kwargs):
        args = ("advance", "--target-id", target_id, "--event-id", event_id, "--kind", kind, "--at", when)
        if slice_number is not None:
            args += ("--slice", str(slice_number))
        return cli(label, *args, **kwargs)

    def lookup(label):
        return cli(label, "lookup", "--target-id", target_id)

    cli("unconfigured_private_read_only", "lookup", "--target-id", target_id, wanted=2, reason="unable to open database file")
    require(snapshot(db) is None, "READ_ONLY_CREATED_DATABASE")
    wrong = out / "read_only_profile_scope_negative.json"
    foreign = target["target"] | {"scope": "read_only"}
    save(wrong, target | {"target": foreign, "target_id": hash_body(foreign)})
    cli("original_replay_rejects_read_only_scope", "submit", "--target", wrong, *import_arguments,
        wanted=2, reason="TARGET_SCOPE_MISMATCH")
    require(snapshot(db)["events"] == 0, "READ_ONLY_SCOPE_PRODUCED_AN_EVENT")

    pending = cli("submit_original_local_P1_target", "submit", "--target", good, *import_arguments)
    pre_read = snapshot(db)
    require(lookup("read_native_intent_before_claim_in_fresh_process") == pending and snapshot(db) == pre_read,
            "ORIGINAL_LOOKUP_WRITE_OR_CHANGED_PENDING")
    stale_open = snapshot(db)
    cli("late_open_receipt_cannot_claim", "receive-open", "--target-id", target_id,
        "--event-id", "audit-late-open", "--received-at", "2026-12-08T14:30:01Z",
        wanted=2, reason="CLAIM_OUTSIDE_OPENING_OR_ALREADY_CLAIMED")
    require(snapshot(db) == stale_open, "LATE_OPEN_WRITE")
    event("synthetic_original_intent_claim", "audit-claim", "claim", OPENED)
    event("first_partial_fill", "audit-fill-one", "match", OPENED, 1)
    unknown = event("record_unknown_in_original_intent", "audit-unknown", "unknown", "2026-12-08T14:30:05Z")
    require((unknown["status"], unknown["reserved_cash"], unknown["reserved_quantity"]) ==
            ("QUERY_ORIGINAL", "84.50", "8.000000"), "UNCONFIRMED_TAIL_CHANGED_OCCUPANCY")
    event("later_confirmed_fill_in_same_original_intent", "audit-fill-two", "match", "2026-12-08T14:30:10Z", 2)
    proof = snapshot(db)
    actual = lookup("reopen_after_late_read_receipt")
    require((actual["status"], actual["quantity"], actual["cash"], actual["fees"], actual["reserved_cash"]) ==
            ("QUERY_ORIGINAL", "4.000000", "959.00", "1.00", "63.00"), "LATE_CONFIRMED_FILL_OR_BALANCE_MISMATCH")
    require(event("same_receipt_exact_replay", "audit-fill-two", "match", "2026-12-08T14:30:10Z", 2) == actual
            and snapshot(db) == proof, "EXACT_DUPLICATE_REWROTE_ORIGINAL")
    event("backdated_duplicate_refused", "audit-fill-two-early-alias", "match", "2026-12-08T14:30:09Z", 2,
          wanted=2, reason="REPLAY_BEFORE_FIRST_RECEIPT")
    event("same_event_changed_payload_refused", "audit-fill-two", "match", "2026-12-08T14:30:11Z", 2,
          wanted=2, reason="EVENT_CONTENT_CONFLICT")
    require(snapshot(db) == proof, "REFUSED_REPLAY_MUTATED_LEDGER")
    require(event("later_transport_alias_same_fill", "audit-fill-two-later-alias", "match", "2026-12-08T14:30:12Z", 2)
            == actual, "DUPLICATE_ALIAS_MUTATED_BALANCES")
    alias = snapshot(db)
    require(alias["events"] == proof["events"] and alias["fills"] == proof["fills"]
            and alias["duplicate_transport_aliases"] == proof["duplicate_transport_aliases"] + 1,
            "FILL_RECORDED_FOR_DUPLICATE_TRANSPORT_ALIAS")
    final_model = event("record_confirmed_synthetic_cancel", "audit-remainder-cancel", "cancel", "2026-12-08T14:31:00Z")
    closed_file = snapshot(db)
    event("new_fill_after_simulated_terminal_refused", "audit-post-terminal-fill", "match",
          "2026-12-08T14:31:02Z", 3, wanted=2, reason="INTENT_TERMINAL")
    require(snapshot(db) == closed_file and lookup("reopen_same_terminal_book") == final_model
            and pin(PORTAL/"local/policies.sqlite3") == before, "READBACK_OR_PROTECTED_PRODUCTION_STATE_CHANGED")
    require(final_model["status"] == "PARTIAL_REMAINDER_CANCELLED" and final_model["reserved_cash"] == "0.00",
            "ONLY_THE_CONFIRMED_FIXTURE_CANCEL_RELEASES_THE_RESERVATION")
    history = cli("original_history_reopens_simulated_fill_event_and_read_time", "history", "--account", PAPER_ACCOUNT)
    verified_fills = [item for item in history["events"] if item.get("fill")]
    require(len(verified_fills) == 2 and snapshot(db) == closed_file, "READ_ONLY_HISTORY_ADDED_FILLS")
    second = verified_fills[-1]["fill"]
    require(second["occurred_at"] == OPENED and second["available_at"] == "2026-12-08T14:30:10Z",
            "LATE_RECEIPT_WAS_BACKDATED")
    # The durable receipt keeps only the fields needed to confirm the already known synthetic status.
    for row in commands:
        if row["case"] == "original_history_reopens_simulated_fill_event_and_read_time":
            row["result"] = {"fill_count": len(verified_fills), "late_fill": second}
    return {"original_commands": commands, "synthetic_sqlite": closed_file, "model_execution": {
        "once_only_confirmed_fills": len(verified_fills), "late_fill_exchange_time": second["occurred_at"],
        "late_fill_available_time": second["available_at"], "final_status": final_model["status"],
        "final_cash": final_model["cash"], "final_qty": final_model["quantity"], "final_fees": final_model["fees"]},
        "canonical_policy_bytes_unchanged": True}


def main():
    name, = sys.argv[1:]
    require(re.fullmatch(r"[A-Za-z0-9_-]+", name) is not None, "ISOLATED_NEW_RESULT_DIRECTORY_REQUIRED")
    out = HERE / name
    out.mkdir()
    actual = local_inventory()
    checks = recheck(out, actual)
    result = {"status": "LOCAL_ORIGINAL_REPLAY_VERIFIED_TIGER_PRODUCTION_UNCONFIGURED",
              "checked_at_utc": datetime.now(timezone.utc).isoformat(), "current_project_inventory": actual,
              "source_pins": [pin(p) for p in (MODE_SPEC, LEDGER, MARKET, P1, Path(__file__))],
              "isolated_original_proofs": checks, "Tiger_calls": 0, "real_account_actions": 0,
              "real_orders": 0, "real_broker_receipts": 0, "business_authorization_created": False}
    print(json.dumps(save(out/"RESULT.json", result), ensure_ascii=False))


if __name__ == "__main__":
    main()
