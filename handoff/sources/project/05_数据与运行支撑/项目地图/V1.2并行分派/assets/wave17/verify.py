"""Run standard CLI, SQLite, 04 and loopback Portal checks in a disposable wave17 copy."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import urlopen

WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
LANES = Path("05_数据与运行支撑/项目地图/V1.2并行分派")
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
AUTH = PORTAL / "domains/user_config/option_research.py"
CAT = AUTH.with_name("option_research_packets.json")
SOURCE_CLASS = "SYNTHETIC_WAVE17_ONLY"
ENV = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}


def utc_now():
    return datetime.now(timezone.utc)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(raw):
    return sha256(raw).hexdigest()


def json_file(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encoded(value) + b"\n")
    return digest(path.read_bytes())


def fixtures():
    cfg = {
        "account_id": "V12-LOCAL-SIMULATION", "strategy_id": "WAVE17-SYNTHETIC:SPX-cash",
        "asset_class": "OPTION", "model_basis": "managed_cash_settled_option", "currency": "USD",
        "scope": "historical_research_only", "entry_fee_per_contract_usd": "0.65",
        "matching": "modeled_buy_at_received_ask_then_expire_at_official_set",
    }
    name = "OSI:SPX   230915C04490000"
    return cfg, {
        "contract": dict(instrument_id=name, currency="USD", style="European",
                         settlement_type="cash_standard_am_set", right="call", strike="4490.00",
                         premium_multiplier_usd=100, expiration="2023-09-15",
                         settlement_reference_at="2023-09-15T13:30:00Z",
                         last_trade_at="2023-09-14T20:15:00Z", source_available_at="2023-08-01T00:00:00Z"),
        "target": dict(schema_version="V1.2.02.managed_historical_option_target.v1", publisher="02",
                       scope=cfg["scope"], mode="local_historical_replay", account_id=cfg["account_id"],
                       strategy_id=cfg["strategy_id"], asset_class="OPTION", currency="USD",
                       instrument_id=name, side="buy_to_open", quantity=2, max_premium_per_point="3.50",
                       decision_at="2023-09-14T15:25:00Z", earliest_execution_at="2023-09-14T15:30:00Z",
                       expires_at="2023-09-14T15:32:00Z"),
        "quote": dict(instrument_id=name, price_unit="USD_per_point", bid="2.75", ask="3.25",
                      ask_size_contracts=9, bid_size_contracts=10, observed_at="2023-09-14T15:29:57Z",
                      source_available_at="2023-09-14T15:29:58Z", execution_at="2023-09-14T15:30:00Z",
                      valid_until="2023-09-14T15:30:01Z"),
        "settlement": dict(instrument_id=name, publisher="Cboe", symbol="SET", value="4494.30",
                           price_type="official_special_opening_quotation", business_date="2023-09-15",
                           reference_at="2023-09-15T13:30:00Z", source_available_at="2023-09-15T14:00:00Z",
                           recognize_at="2023-09-15T14:00:02Z", cash_value_date="2023-09-18"),
        "posting": dict(instrument_id=name, basis="documented_cash_value_schedule", cash_value_date="2023-09-18",
                        source_available_at="2023-08-01T00:00:00Z", modeled_posting_at="2023-09-18T20:00:00Z"),
    }


def seal_case(root, name, policy, edit=lambda *_: None):
    config, records = fixtures()
    received = dict(contract="2023-08-01T00:01:00Z", target="2023-09-14T15:26:00Z",
                    quote="2023-09-14T15:29:59Z", settlement="2023-09-15T14:00:01Z",
                    posting="2023-08-01T00:01:00Z")
    conditions = {"source_class": SOURCE_CLASS, "user_role": "user", "show_terms": True, "review_decision": "accepted_for_managed_replay",
                  "approval_expiry": (utc_now() + timedelta(days=1)).isoformat()}
    edit(config, records, received, conditions)
    records["target"] = {"status": "TARGET", "target_id": digest(encoded(records["target"])), "target": records["target"]}
    base = Path("synthetic_fixture") / name

    def ref(filename, value):
        relative = base / (filename + ".json")
        return {"path": str(relative), "sha256": json_file(root / relative, value)}

    kind = conditions["source_class"]
    manifest = {"schema": "03.managed_cash_option_evidence.v1", "source_class": kind}
    for key, value in records.items():
        source = ref(key, value)
        intake = ref(key + "_intake", {"kind": "historical_project_intake", "source_class": kind,
                     "evidence_kind": key, "source_sha256": source["sha256"],
                     "receipt_id": "SYNTHETIC-" + name + "-" + key, "received_at": received[key]})
        manifest[key] = {"source": source, "intake": intake}
    ev = ref("evidence", manifest)
    packet = ref("packet", {"schema": "03.managed_cash_option_packet.v1", "config": config,
                            "evidence_sha256": ev["sha256"]})
    scope = "managed_cash_option_historical_paper_only"
    rt = (utc_now() - timedelta(minutes=5))
    review = ref("review", {"source_class": kind, "decision": conditions["review_decision"],
                 "review_id": "SYNTHETIC-REVIEW-" + name, "scope": scope, "reviewed_at": rt.isoformat(),
                 "packet_sha256": packet["sha256"], "evidence_sha256": ev["sha256"]})
    terms = {"scope": scope, "live_order_authority": False, "packet_sha256": packet["sha256"],
             "evidence_sha256": ev["sha256"], "review_sha256": review["sha256"],
             "effective_at": (rt + timedelta(minutes=2)).isoformat(), "expires_at": conditions["approval_expiry"],
             "policy_id": policy["config_id"], "policy_sha256": digest(encoded(policy)),
             "capital_limit_usd": "1200.00", "historical_experiment_id": config["strategy_id"]}
    token = digest(encoded(terms))

    def message(role, typ, when, message_text):
        return {"timestamp": when.isoformat(), "type": "response_item",
                "payload": {"type": "message", "role": role, "content": [{"type": typ, "text": message_text}]}}

    shown = f"现金结算期权历史模拟审批 {token}"
    if conditions["show_terms"]:
        shown += "\n" + encoded(terms).decode()
    chat = ref("native_synthetic_chat", {"source_class": kind, "session_id": "SYNTHETIC-SESSION-" + name,
               "presentation": message("assistant", "output_text", rt, shown),
               "decision": message(conditions["user_role"], "input_text", rt + timedelta(minutes=1),
                                   f"批准现金结算期权历史模拟 {token}")})
    approval = ref("approval", {"native_chat": chat, "terms": terms})
    return {"packet": packet, "review": review, "evidence": ev, "approval": approval}


def check(out):
    root = out / "synthetic_mirror"
    shutil.copytree(WAVE / "mirror", root, ignore=shutil.ignore_patterns(".git", "__pycache__"))
    portal = root / PORTAL
    # The standard server initializes the existing opportunities views on startup.
    # Stage their sealed local inputs inside this copy as well.
    rels = [
        LANES/"research/real_handoff.py", LANES/"research/RESULT.json",
        LANES/"research/wave6/RESULT.json", LANES/"research/wave6/replay.json",
        LANES/"research/wave6/public_sources.json", LANES/"research/wave8/RESULT.json",
        LANES/"research/wave8/temporary_intake.json", LANES/"research/wave10/RESULT.json",
        LANES/"research/wave10/replay.json",
    ]
    for folder in (LANES/"research/run", LANES.parent/"V1.2_P1共用测试包_1.0.0",
                   Path("01_投资目标与研究/V1.2判断卡制作")):
        rels.extend(path.relative_to(PROJECT) for pattern in ("*.json","*.py")
                    for path in (PROJECT/folder).glob(pattern))
    for relative in rels:
        (root/relative).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(PROJECT/relative, root/relative)
    state = out / "state"
    policies = state / "policies.sqlite3"
    commands = []
    def run(label, args, *, cwd=portal, code=0, reason=None):
        cmd = [sys.executable, *map(str, args)]
        proc = subprocess.run(cmd, capture_output=True, env=ENV, text=True, cwd=cwd, timeout=25)
        (out / f"{label}.stdout").write_text(proc.stdout)
        if proc.stderr:
            (out / f"{label}.stderr").write_text(proc.stderr)
        commands.append(dict(case=label, cmd=cmd, cwd=str(cwd), expected_exit=code, exit=proc.returncode))
        try:
            result = json.loads(proc.stdout)
        except json.JSONDecodeError:
            raise AssertionError((label, proc.returncode, proc.stderr, proc.stdout))
        assert proc.returncode == code and (reason is None or result.get("reason") == reason), (label, result, proc.stderr)
        return result

    base = ("-m", "domains.user_config.replay", "--policy-db", policies)
    history = ("-m", "domains.historical_performance.admitted", "--state-dir", state)
    setup = r"""
from pathlib import Path
import json, sys
from domains.user_config.store import SimulationPolicies, document
store = SimulationPolicies(Path(sys.argv[1]))
store.initialize()
scope = "cash_option"
head = store.state(scope)["revision"]
settings = dict(budget="1500", currency="USD", risk_preference="WAVE17 SYNTHETIC ONLY",
                max_order_qty="2", max_positions=1, max_position_pct="90",
                max_gross_exposure_pct="90", max_drawdown_pct="75",
                limit_action="block_new", drawdown_action="block_new")
if sys.argv[2] == "draft":
    r = store.mutate("draft", scope, head, "synthetic_wave17", settings=settings)
elif sys.argv[2] == "activate":
    draft = store.state(scope)["draft"]
    r = store.mutate("activate", scope, head, "synthetic_wave17", draft_id=draft["config_id"],
                     draft_hash=document(draft)[1], confirmed=True)
else:
    r = store.mutate("withdraw", scope, head, "synthetic_wave17", active_id=store.state(scope)["effective"]["config_id"],
                     confirmed=True)
print(json.dumps(r, ensure_ascii=False))
"""
    run("draft_only", ("-c", setup, policies, "draft"))
    active = run("explicit_activation", ("-c", setup, policies, "activate"))
    only_draft = out / "draft-test" / "policies.sqlite3"
    run("second_database_only_draft", ("-c", setup, only_draft, "draft"))
    entries = {}
    for label, edit in {
        "call": lambda *_: None,
        "put_itm": lambda c,r,_,k: (
            [v.update(instrument_id=v["instrument_id"].replace("915C", "915P")) for v in r.values()],
            r["contract"].update(right="put"), r["settlement"].update(value="4487.60"),
            r["posting"].update(modeled_posting_at="2023-09-19T00:30:00Z")),
        "put_otm": lambda c,r,_,k: (
            c.update(strategy_id="WAVE17-SYNTHETIC:SPX-OTM"),
            [v.update(instrument_id=v["instrument_id"].replace("915C", "915P")) for v in r.values()],
            r["contract"].update(right="put"), r["target"].update(strategy_id=c["strategy_id"])),
        "ask_size": lambda c,r,_,k: r["quote"].update(ask_size_contracts=1),
        "late_quote": lambda c,r,t,k: t.update(quote="2023-09-14T15:30:01Z"),
        "stale_quote": lambda c,r,t,k: r["quote"].update(valid_until=r["quote"]["execution_at"]),
        "late_target": lambda c,r,t,k: t.update(target="2023-09-14T15:30:00Z"),
        "wrong_strategy": lambda c,r,_,k: r["target"].update(strategy_id="OTHER-STRATEGY"),
        "fractional": lambda c,r,_,k: r["target"].update(quantity="1.5"),
        "wrong_multiplier": lambda c,r,_,k: r["contract"].update(premium_multiplier_usd=10),
        "physical": lambda c,r,_,k: r["contract"].update(settlement_type="physical_etf_shares", style="American"),
        "official_reference_missing": lambda c,r,_,k: r["settlement"].update(price_type="underlier_close"),
        "late_publication": lambda c,r,_,k: r["settlement"].update(source_available_at="2023-09-15T16:00:00Z"),
        "unknown_historical_receipt": lambda c,r,t,k: t.update(settlement=None),
        "early_cash": lambda c,r,_,k: r["posting"].update(modeled_posting_at="2023-09-15T13:20:00Z"),
        "wrong_value_date": lambda c,r,_,k: r["posting"].update(cash_value_date="2023-09-19"),
        "oversize_risk": lambda c,r,_,k: r["target"].update(quantity=3),
        "premium_limit": lambda c,r,_,k: r["target"].update(max_premium_per_point="3.00"),
        "wrong_user_role": lambda c,r,_,k: k.update(user_role="assistant"),
        "terms_not_shown": lambda c,r,_,k: k.update(show_terms=False),
        "wrong_review": lambda c,r,_,k: k.update(review_decision="research_only"),
        "expired_authority": lambda c,r,_,k: k.update(approval_expiry=(utc_now()-timedelta(seconds=5)).isoformat()),
        "revised_same_target": lambda c,r,_,k: c.update(entry_fee_per_contract_usd="0.66"),
    }.items():
        entries[label] = seal_case(root, label, active, edit)

    def start_args(label, *, policy_db=policies, scope="cash_option", capital="1000.00", expect=None):
        packet = entries[label]["packet"]
        args = ("-m", "domains.user_config.replay", "--policy-db", policy_db, "start", "--policy-scope", scope,
                "--packet", root / packet["path"], "--packet-sha256", packet["sha256"], "--capital", capital)
        return (*args, "--expected-policy-id", expect) if expect else args

    # Prove that the delivery mirror uses an empty catalog, before changing only the test copy's trust anchors.
    empty = (root / CAT).read_bytes()
    assert json.loads(empty)["packets"] == {}
    run("default_empty_rejects_generated_packet", start_args("call"),
        code=2, reason="OPTION_HISTORICAL_PACKET_NOT_APPROVED")
    for index, archive in enumerate((LANES/"research/wave4/moderator_recheck/evidence.json",
                                      LANES/"assets/wave8/fixture/evidence.json"), start=1):
        source = PROJECT / archive
        before = digest(source.read_bytes())
        denied = run(f"actual_research_archive_{index}_rejected",
                     (*base, "start", "--policy-scope", "cash_option", "--packet", source, "--packet-sha256", before),
                     code=2, reason="OPTION_HISTORICAL_PACKET_NOT_APPROVED")
        assert digest(source.read_bytes()) == before
        gaps, = denied["evidence"]["archived_source_gaps"].values()
        assert "quote_source_first_available_at" in gaps and "official_set_first_published_at" in gaps
    formal = (root / AUTH).read_text()
    rows = {case["packet"]["sha256"]: case for case in entries.values()}
    test_catalog_sha = json_file(root / CAT, {"schema": "03.managed_cash_option_registry.v1", "packets": rows})
    run("patched_catalog_without_trust_anchor_denied", start_args("call"),
        code=2, reason="OPTION_APPROVAL_CATALOG_HASH_MISMATCH")
    anchored = formal.replace(digest(empty), test_catalog_sha)
    (root / AUTH).write_text(anchored)
    run("synthetic_approval_rejected_under_production_source_class", start_args("call"),
        code=2, reason="OPTION_EXACT_NATIVE_USER_APPROVAL_REQUIRED")
    (root / AUTH).write_text(anchored.replace('SOURCE_CLASS = "verified_historical_project_archive"',
                                               'SOURCE_CLASS = "SYNTHETIC_WAVE17_ONLY"'))

    negatives = {
        "ask_size": "OPTION_DISPLAYED_ASK_SIZE_EXCEEDED", "late_quote": "OPTION_QUOTE_CLOCK_INVALID",
        "stale_quote": "OPTION_QUOTE_CLOCK_INVALID", "late_target": "OPTION_02_TARGET_CLOCK_INVALID",
        "wrong_strategy": "OPTION_02_TARGET_OR_STRATEGY_BINDING_INVALID",
        "fractional": "OPTION_REQUIRES_POSITIVE_WHOLE_CONTRACTS",
        "wrong_multiplier": "OPTION_CONTRACT_OUTSIDE_APPROVED_MODEL",
        "physical": "PHYSICAL_OPTION_CANNOT_CASH_SETTLE", "official_reference_missing": "OPTION_OFFICIAL_SETTLEMENT_IDENTITY_INVALID",
        "late_publication": "OPTION_SETTLEMENT_AVAILABILITY_OR_POSTING_CLOCK_INVALID",
        "unknown_historical_receipt": "OPTION_HISTORICAL_PROJECT_INTAKE_REQUIRED",
        "early_cash": "OPTION_SETTLEMENT_AVAILABILITY_OR_POSTING_CLOCK_INVALID",
        "wrong_value_date": "OPTION_CASH_VALUE_DATE_OR_RECEIPT_INVALID",
        "oversize_risk": "ORDER_QUANTITY_LIMIT_EXCEEDED", "premium_limit": "OPTION_PREMIUM_LIMIT_EXCEEDED",
        "wrong_user_role": "OPTION_NATIVE_APPROVAL_MESSAGE_REQUIRED",
        "terms_not_shown": "OPTION_EXACT_NATIVE_USER_APPROVAL_REQUIRED",
        "wrong_review": "OPTION_CONTROLLER_REVIEW_REQUIRED", "expired_authority": "OPTION_APPROVAL_NOT_EFFECTIVE",
    }
    run("draft_policy_rejects", start_args("call", policy_db=only_draft), code=2, reason="POLICY_NOT_AVAILABLE")
    run("other_scope_stock_cannot_borrow_option_approval", start_args("call", scope="value"),
        code=2, reason="HISTORICAL_PACKET_NOT_APPROVED")
    run("other_scope_etf_cannot_borrow_option_approval", start_args("call", scope="etf"),
        code=2, reason="ETF_HISTORICAL_PACKET_NOT_APPROVED")
    run("policy_budget_rejects", start_args("call", capital="1501.00"), code=2, reason="BUDGET_EXCEEDED")
    run("user_approval_capital_rejects", start_args("call", capital="1300.00"), code=2, reason="OPTION_APPROVED_CAPITAL_EXCEEDED")
    run("cash_premium_and_fees_reject", start_args("call", capital="650.00"),
        code=2, reason="OPTION_PREMIUM_AND_FEES_EXCEED_CASH")
    for case, error in negatives.items():
        run(case, start_args(case), code=2, reason=error)
    denial = run("oversize_risk_audit_persisted", start_args("oversize_risk", expect=active["config_id"]),
                 code=2, reason="ORDER_QUANTITY_LIMIT_EXCEEDED")
    assert denial["decision"]["status"] == "risk_rejected" and not denial["decision"]["execution_permitted"]
    with sqlite3.connect(policies) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name='portfolio_events'").fetchone() is None
    quote_path = root / "synthetic_fixture/call/quote.json"
    original_quote = quote_path.read_bytes()
    quote_path.write_bytes(original_quote + b" ")
    try:
        run("changed_sealed_quote_rejected", start_args("call"), code=2, reason="OPTION_SEALED_EVIDENCE_CHANGED")
    finally:
        quote_path.write_bytes(original_quote)

    rollback = """
from datetime import timedelta
from pathlib import Path
import json, sys
from domains.user_config import replay
store = replay.shared_store(Path(sys.argv[1]))
prepared = replay.prepare(store, Path(sys.argv[2]), sys.argv[3], 'cash_option', '1000.00')
try:
    replay.engine.persist(Path(sys.argv[4]), prepared.candidate)
except ValueError as error:
    assert str(error) == 'MANAGED_OPTION_POLICY_ENTRY_REQUIRED'
else:
    raise AssertionError('unmanaged option wrote a book')
fake_time = replay.now() + timedelta(days=2)
def expire():
    replay.now = lambda: fake_time
try:
    replay.commit(store, prepared, before_final_check=expire)
except replay.Rejected as error:
    print(json.dumps({'reason': error.code}))
else:
    raise AssertionError('expired authority was committed')
"""
    packet = entries["call"]["packet"]
    unattested = out / "bypass.sqlite3"
    run("end_of_transaction_authority_expiry_rolls_back",
        ("-c", rollback, policies, root / packet["path"], packet["sha256"], unattested),
        reason="OPTION_APPROVAL_NOT_EFFECTIVE")
    assert not unattested.exists()
    with sqlite3.connect(policies) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name='portfolio_events'").fetchone() is None
        assert db.execute("SELECT count(*) FROM portal_records WHERE kind='managed_cash_option_target'").fetchone() == (0,)

    results = {}
    for case, final_nav, pnl, upper, cash_due in (
            ("call", "1208.70", "20.87000000", 4, "860.00"),
            ("put_itm", "828.70", "-17.13000000", 4, "480.00"),
            ("put_otm", "348.70", "-65.13000000", 3, "0.00")):
        # Real subprocesses race for the same canonical SQLite writer.
        with ThreadPoolExecutor(2) as pool:
            future = pool.submit(run, case + "_delivery_a", start_args(case))
            response_b = run(case + "_delivery_b", start_args(case))
            response_a = future.result()
        assert {response_a["replayed"], response_b["replayed"]} == {False, True}
        receipt = response_a["admission"]
        assert receipt == response_b["admission"]
        run_id = receipt["run_id"]
        read = (*base, "read", "--run-id", run_id)
        native = run(case + "_03_read", read)
        assert native["admission"] == receipt
        events = native["book"]["events"]
        assert events[-1]["event_upper_seq"] == upper and events[-1]["nav_exact"] == final_nav
        assert events[1]["fills"][0]["notional"] == "650.00" and events[2]["cash"] == "348.70"
        assert events[2]["nav_exact"] == "948.70" and events[3]["cash_receivables_total"] == cash_due
        assert sum(row["kind"] == "option_cash_posting" for row in events) == (upper == 4)
        earlier = datetime.fromisoformat(receipt["admitted_at"]) - timedelta(microseconds=1)
        run(case + "_03_before_admit", (*read, "--decision-at", earlier.isoformat()),
            code=2, reason="ADMISSION_NOT_YET_AVAILABLE")
        publish = (*history, "publish", "--source-run-id", run_id, "--event-upper-seq", str(upper),
                   "--experiment-id", native["book"]["config"]["strategy_id"], "--policy-scope", "cash_option")
        publication = run(case + "_04_publish", publish)
        assert run(case + "_04_publish_again", publish) == publication
        report = publication["history"]["performance"]
        assert (report["closing_nav"], report["net_return_pct"], report["fees"]) == (final_nav, pnl, "1.30")
        assert report["source_ledger_id"] == events[-1]["ledger_id"]
        assert publication["reconciled_fills"] == 1
        assert all(v["status"] == "missing" for v in report["benchmarks"].values())
        results[case] = {"admission": receipt, "03_read": read, "04_publish": publish, "published": publication}
    run("different_capital_duplicate_target_rejected", start_args("call", capital="1001"),
        code=2, reason="OPTION_TARGET_ALREADY_SETTLED")
    run("different_packet_same_target_rejected", start_args("revised_same_target"),
        code=2, reason="OPTION_TARGET_ALREADY_SETTLED")
    run("withdrawal", ("-c", setup, policies, "withdraw"))
    run("withdrawn_policy_blocks_duplicate_delivery", start_args("call"), code=2, reason="POLICY_NOT_AVAILABLE")
    for case, entry in results.items():
        assert run(case + "_03_read_after_withdrawal", entry["03_read"])["admission"] == entry["admission"]
        assert run(case + "_04_republish_after_withdrawal", entry["04_publish"]) == entry["published"]

    with sqlite3.connect(policies) as db:
        counters = {table: db.execute("SELECT count(*) FROM " + table).fetchone()[0]
                    for table in ("replay_admissions", "portfolio_events", "portfolio_runs")}
        assert counters == {"replay_admissions": 3, "portfolio_events": 14, "portfolio_runs": 3}
        assert db.execute("SELECT count(*) FROM portal_records WHERE kind='managed_cash_option_target'").fetchone() == (3,)
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE name IN ('option_events','option_runs')").fetchone() == (0,)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)

    entry = results["call"]
    admit_id = entry["admission"]["run_id"]
    cutoff = entry["published"]["publication"]["feedback_available_at"]
    earlier = (datetime.fromisoformat(cutoff) - timedelta(microseconds=1)).isoformat()
    with socket.socket() as available:
        available.bind(("127.0.0.1", 0))
        port = available.getsockname()[1]
    server_cmd = [sys.executable, str(portal / "serve.py"), "--port", str(port), "--state-dir", str(state)]
    http = []
    prior_http_dbs = {p: digest(p.read_bytes()) for p in (policies, state/"admitted_history.sqlite3")}
    for number in (1, 2):
        with (out / f"portal_{number}.log").open("w") as log, subprocess.Popen(
                server_cmd, cwd=portal, stdout=log, stderr=log, env=ENV) as server:
            try:
                for _ in range(100):
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=.1):
                            break
                    except OSError:
                        assert server.poll() is None, (out/f"portal_{number}.log").read_text()
                        time.sleep(.025)
                def get(path):
                    with urlopen(f"http://127.0.0.1:{port}" + path, timeout=5) as response:
                        body = response.read()
                        http.append({"launch":number, "path":path, "status":response.status, "sha256":digest(body)})
                        return body
                api = "/api/admitted-research-history/" + admit_id
                assert json.loads(get(api + "?" + urlencode({"decision_at":earlier})))["status"] == "not_yet_available"
                visible = json.loads(get(api + "?" + urlencode({"decision_at":cutoff})))
                assert visible["status"] == "available" and visible["report"]["closing_nav"] == "1208.70"
                assert visible["run"]["policy_id"] == active["config_id"]
                page = "/apps/web/admitted-research-history"
                assert "现金结算期权历史模拟".encode() in get(page + "?" + urlencode({"decision_at":cutoff}))
                body = get(page + "?" + urlencode({"run_id":admit_id,"decision_at":cutoff}))
                for label in ("期权结算", "官方 SET 值", "历史项目接收", "模型现金入账", "4494.30", "1208.70"):
                    assert label.encode() in body, label
                (out / f"portal_{number}_detail.html").write_bytes(body)
            finally:
                server.terminate()
                server.wait(timeout=5)
    assert prior_http_dbs == {p: digest(p.read_bytes()) for p in prior_http_dbs}
    assert (WAVE/"mirror"/CAT).read_bytes() == empty
    json_file(out / "verification.json", {"status":"PASS_SYNTHETIC_MANAGED_CASH_OPTION", "commands":commands,
             "native_http": {"server_cmd": server_cmd, "responses":http}, "sqlite_counts":counters,
             "production_catalog_entries":0, "real_admission_count":0,
             "cases":{case: {"run_id": entry["admission"]["run_id"],
                             "report_id": entry["published"]["history"]["performance"]["report_id"],
                             "closing_nav": entry["published"]["history"]["performance"]["closing_nav"]}
                      for case, entry in results.items()}})
    print(f"PASS {len(commands)} standard subprocess calls and {len(http)} Portal reads.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    out = parser.parse_args().output.resolve()
    assert out.parent == WAVE
    out.mkdir(exist_ok=False)
    check(out)
