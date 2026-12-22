"""Run the canonical replay, publication, feedback and HTTP routes with private fixture trust."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
ROOT = ENGINE.parents[1]
KEY = "physical_option"
CLASS = "isolated_physical_option_acceptance_only"
SETTINGS = {
    "budget": "51000", "currency": "USD", "risk_preference": "isolated acceptance",
    "max_order_qty": "3", "max_positions": "2", "max_position_pct": "100",
    "max_gross_exposure_pct": "100", "max_drawdown_pct": "100",
    "limit_action": "block_new", "drawdown_action": "block_new",
}
ACCOUNT = "V12-LOCAL-SIMULATION"
RECEIPT_ACCOUNT = "ISOLATED-OPTIONS-RECEIPTS"
SPY = "SHARADAR:118691"
DECISION = "2024-12-19T14:29:50Z"
EXECUTION = "2024-12-19T14:30:00Z"
EXPIRY = "2024-12-20T22:30:00Z"
SOURCE = "2024-12-23T21:00:30Z"
TERMINAL = "2024-12-23T21:01:00Z"
OPENER = build_opener(ProxyHandler({}))
CHECKS = []


def doc(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(raw):
    return sha256(raw).hexdigest()


def pin(path, value):
    raw = doc(value).encode()
    path.write_bytes(raw)
    return {"path": str(path.relative_to(ROOT)), "sha256": digest(raw)}


def fixture(folder, name, policy, *, mode="exercise", change=None):
    directory = folder / name
    directory.mkdir()
    instrument = "OSI:SPY   241220C00440000"
    strategy = "fixture:SPY:" + name
    config = {"scope": "historical_research_only", "asset_class": "OPTION",
              "model_basis": "managed_physically_settled_option", "currency": "USD", "strategy_id": strategy,
              "account_id": ACCOUNT, "matching": "modeled_buy_at_received_ask_then_confirm_spy_expiry",
              "entry_fee_per_contract_usd": "1.00", "evidence_account_id": RECEIPT_ACCOUNT}
    target = {"publisher": "02", "schema_version": "V1.2.02.managed_historical_option_target.v1",
              "scope": "historical_research_only", "mode": "local_historical_replay", "asset_class": "OPTION",
              "account_id": ACCOUNT, "currency": "USD", "strategy_id": strategy, "side": "buy_to_open",
              "instrument_id": instrument, "quantity": 1, "decision_at": DECISION,
              "earliest_execution_at": EXECUTION, "expires_at": "2024-12-19T14:31:00Z", "max_premium_per_point": "1.10"}
    old = "2024-12-19T13:30:00Z"
    contract = {"instrument_id": instrument, "underlying_id": SPY, "currency": "USD", "style": "American",
                "right": "call", "settlement_type": "physical_etf_shares", "standard_unadjusted": True,
                "premium_multiplier_usd": 100, "deliverable_shares": 100, "expiration": "2024-12-20",
                "exercise_cutoff_at": EXPIRY, "last_trade_at": "2024-12-20T21:00:00Z",
                "strike": "440.00", "source_available_at": old}
    quote = {"instrument_id": instrument, "execution_at": EXECUTION, "bid": "0.90", "ask": "1.00",
             "observed_at": "2024-12-19T14:29:56Z", "source_available_at": "2024-12-19T14:29:57Z",
             "valid_until": "2024-12-19T14:30:08Z", "bid_size_contracts": 4, "ask_size_contracts": 2,
             "price_unit": "USD_per_point"}
    disposition = {"account_id": RECEIPT_ACCOUNT, "instrument_id": instrument, "reference": "fixture-decision",
                   "status": "confirmed_terminal", "contracts": 1, "decision": mode, "confirmed_at": EXPIRY,
                   "modeled_terminal_at": TERMINAL, "source_available_at": "2024-12-20T22:31:00Z"}
    records = {"contract": [contract, old], "target": [{"status": "TARGET", "target_id": digest(doc(target).encode()),
                 "target": target}, "2024-12-19T14:29:51Z"], "quote": [quote, "2024-12-19T14:29:58Z"],
               "disposition": [disposition, "2024-12-20T22:32:00Z"]}
    if mode == "exercise":
        leg = {"account_id": RECEIPT_ACCOUNT, "instrument_id": instrument, "settlement_id": "fixture-settlement",
               "disposition_reference": "fixture-decision", "status": "settled", "value_date": "2024-12-23",
               "settled_at": "2024-12-23T20:00:00Z", "source_available_at": "2024-12-23T20:00:10Z"}
        records["share_delivery"] = [{**leg, "security_id": SPY, "quantity": 100, "direction": "credit"}, SOURCE]
        records["cash_delivery"] = [{**leg, "currency": "USD", "amount_usd": "44000.00", "direction": "debit"}, SOURCE]
        records["underlying_mark"] = [{"security_id": SPY, "price_usd": "450.00", "price_unit": "USD_per_fund_share",
                                       "observed_at": "2024-12-23T21:00:00Z", "source_available_at": SOURCE}, SOURCE]
    if change:
        change(config, records)
    manifest = {"schema": "03.managed_physical_option_evidence.v1", "source_class": CLASS}
    for kind, (value, when) in records.items():
        source = pin(directory / (kind + ".json"), value)
        intake = pin(directory / (kind + "_intake.json"), {"kind": "historical_project_intake", "source_class": CLASS,
                     "receipt_id": "fixture-intake-" + kind, "evidence_kind": kind, "source_sha256": source["sha256"],
                     "received_at": when})
        manifest[kind] = {"source": source, "intake": intake}
    evidence = pin(directory / "evidence.json", manifest)
    packet = pin(directory / "packet.json", {"schema": "03.managed_physical_option_packet.v1", "config": config,
                                             "evidence_sha256": evidence["sha256"]})
    now = datetime.now(timezone.utc)
    before = now - timedelta(minutes=8)
    scope = "managed_physical_option_historical_paper_only"
    review = pin(directory / "review.json", {"source_class": CLASS, "decision": "accepted_for_managed_replay",
                 "scope": scope, "review_id": "isolated-review", "packet_sha256": packet["sha256"],
                 "evidence_sha256": evidence["sha256"], "reviewed_at": before.isoformat()})
    terms = {"scope": scope, "live_order_authority": False, "historical_experiment_id": strategy,
             "evidence_account_id": RECEIPT_ACCOUNT, "packet_sha256": packet["sha256"],
             "evidence_sha256": evidence["sha256"], "review_sha256": review["sha256"],
             "policy_id": policy["config_id"], "policy_sha256": digest(doc(policy).encode()),
             "capital_limit_usd": "51000.00", "effective_at": (now - timedelta(minutes=2)).isoformat(),
             "expires_at": (now + timedelta(days=1)).isoformat()}
    token = digest(doc(terms).encode())

    def message(role, kind, text, seconds):
        return {"type": "response_item", "timestamp": (before + timedelta(seconds=seconds)).isoformat(),
                "payload": {"type": "message", "role": role, "content": [{"type": kind, "text": text}]}}

    chat = pin(directory / "chat.json", {"source_class": CLASS, "session_id": "FIXTURE-ONLY",
               "presentation": message("assistant", "output_text", f"实物结算期权历史模拟审批 {token}\n{doc(terms)}", 1),
               "decision": message("user", "input_text", f"批准实物结算期权历史模拟 {token}", 2)})
    approval = pin(directory / "approval.json", {"native_chat": chat, "terms": terms})
    return {"packet": packet, "evidence": evidence, "review": review, "approval": approval}, strategy


def child(catalog, mode, *args):
    sys.path.insert(0, str(ENGINE))
    from domains.user_config import option_research, physical_option_research
    path = Path(catalog)
    option_research.SOURCE_CLASS = CLASS
    physical_option_research.SOURCE_CLASS = CLASS
    physical_option_research.CATALOG = path
    physical_option_research.CATALOG_SHA256 = digest(path.read_bytes())
    approved = json.loads(path.read_bytes())["packets"]
    for row in approved.values():
        pinned = (option_research.replay.PROJECT / row["packet"]["path"]).resolve()
        assert pinned.is_file(), (str(pinned), str(option_research.replay.PROJECT), row["packet"]["path"])
    if mode == "server":
        import serve

        sys.argv = ["serve.py", "--port", "0", "--state-dir", args[0]]
        serve.main()
    if mode == "replay":
        from domains.user_config import replay as entry
    elif mode == "feedback":
        from domains.historical_performance import feedback as entry
    else:
        from domains.historical_performance import admitted as entry
    sys.argv = [mode, *args]
    entry.main()


@contextmanager
def server(catalog, state):
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "child", str(catalog), "server", str(state)]
    with subprocess.Popen(command, cwd=ENGINE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            url = re.search(r"http://127\.0\.0\.1:\d+", process.stdout.readline()).group()
            yield url
        finally:
            process.terminate()
            process.wait(timeout=8)


def http(origin, route, **query):
    with OPENER.open(origin + route + ("?" + urlencode(query) if query else ""), timeout=10) as response:
        assert response.status == 200
        return response.read()


def cli(catalog, mode, args, name, *, reason=None):
    entries = {"replay": "domains.user_config.replay", "admitted": "domains.historical_performance.admitted"}
    command = [sys.executable, "-B"]
    if catalog:
        command += [str(Path(__file__).resolve()), "child", str(catalog), mode]
    else:
        command += ["-m", entries[mode]]
    run = subprocess.run([*command,*map(str,args)], cwd=ENGINE, capture_output=True, text=True, timeout=30)
    assert run.returncode == (2 if reason else 0), (name,run.returncode,run.stdout,run.stderr)
    answer = json.loads(run.stdout)
    assert not reason or answer["reason"] == reason, (name,answer)
    CHECKS.append(name)
    return answer


def actual():
    sys.path.insert(0, str(ENGINE))
    from domains.user_config.store import SimulationPolicies

    formal = ENGINE/"domains/user_config/physical_research_packets.json"
    assert json.loads(formal.read_bytes())["packets"] == {}
    default_db = ENGINE/"local/policies.sqlite3"
    initial = digest(default_db.read_bytes())
    with TemporaryDirectory(dir=HERE) as tmp:
        folder=Path(tmp)
        state = folder/"state"
        state.mkdir()
        db = state/"policies.sqlite3"
        store = SimulationPolicies(db)
        store.initialize()
        draft = store.mutate("draft", KEY, "", "local_api", settings=SETTINGS)
        policy = store.mutate("activate", KEY, draft["config_id"], "local_api", draft_id=draft["config_id"],
                              draft_hash=digest(doc(draft).encode()), confirmed=True)
        variants = {
            "exercised": {},
            "not_exercised": {"mode": "do_not_exercise"},
            "single_leg": {"change": lambda config, values: values.pop("cash_delivery")},
            "wrong_account": {"change": lambda config, values: values["share_delivery"][0].update(account_id="OTHER")},
            "wrong_delivery_amount": {"change": lambda config, values: values["cash_delivery"][0].update(amount_usd="43999.00")},
            "late_mark": {"change": lambda config, values: values["underlying_mark"].__setitem__(1, "2024-12-23T21:03:00Z")},
            "quote_expires": {"change": lambda config, values: values["quote"][0].update(valid_until="2024-12-19T14:30:00Z")},
        }
        entries = {name: fixture(folder, name, policy, **variant) for name,variant in variants.items()}
        catalog = folder/"catalog.json"
        pin(catalog, {"schema":"03.managed_physical_option_registry.v1",
                      "packets":{row["packet"]["sha256"]: row for row,_ in entries.values()}})

        def start_args(name, *, capital="51000.00", scope=KEY):
            packet=entries[name][0]["packet"]
            return ["--policy-db",db,"start","--policy-scope",scope,"--packet",ROOT/packet["path"],
                    "--packet-sha256",packet["sha256"],"--capital",capital,"--expected-policy-id",policy["config_id"]]

        negatives = {"single_leg":"PHYSICAL_OPTION_EVIDENCE_SET_INCOMPLETE",
                     "wrong_account":"PHYSICAL_OPTION_DELIVERY_BINDING_MISMATCH",
                     "wrong_delivery_amount":"PHYSICAL_OPTION_DELIVERY_AMOUNTS_OR_DIRECTIONS_MISMATCH",
                     "late_mark":"PHYSICAL_OPTION_EVIDENCE_NOT_AVAILABLE","quote_expires":"OPTION_QUOTE_CLOCK_INVALID"}
        cli(None,"replay",start_args("exercised"),"production rejects all unapproved fixture packets",
            reason="PHYSICAL_OPTION_HISTORICAL_PACKET_NOT_APPROVED")
        before = digest(db.read_bytes())
        for name, reason in negatives.items():
            cli(catalog,"replay",start_args(name),name,reason=reason)
        cli(catalog,"replay",start_args("exercised",capital="44000.00"),"delivery requires cash after premium and fee",
            reason="PHYSICAL_OPTION_DELIVERY_REQUIRES_AVAILABLE_CASH")
        cli(catalog,"replay",start_args("exercised",scope="cash_option"),"cash scope rejects physical input",
            reason="OPTION_HISTORICAL_PACKET_NOT_APPROVED")
        assert digest(db.read_bytes()) == before
        summaries = {}
        for name, expected in (("exercised",("51899.00",100,"44000.00")),
                               ("not_exercised",("50899.00",0,"0.00"))):
            args = start_args(name)
            receipt = cli(catalog,"replay",args,name + " native replay")["admission"]
            run_id = receipt["run_id"]
            assert cli(catalog,"replay",args,name + " duplicate returns same admission") == {
                "status":"accepted","replayed":True,"admission":receipt}
            cli(catalog,"replay",start_args(name,capital="50000.00"),name + " target cannot be used in another run",
                reason="OPTION_TARGET_ALREADY_SETTLED")
            book = cli(catalog,"replay",["--policy-db",db,"read","--run-id",run_id],name + " native ledger reopen")["book"]
            last = book["events"][-1]
            assert (last["nav_exact"],last["option_detail"]["share_quantity"],last["option_detail"]["exercise_debit_usd"]) == expected
            assert last["fees_to_date"] == "1.00"
            when=datetime.fromisoformat(receipt["admitted_at"])-timedelta(microseconds=1)
            cli(catalog,"replay",["--policy-db",db,"read","--run-id",run_id,"--decision-at",when.isoformat()],
                name + " historical cutoff before admission",reason="ADMISSION_NOT_YET_AVAILABLE")
            args=["--state-dir",state,"publish","--source-run-id",run_id,"--event-upper-seq","3",
                  "--experiment-id",entries[name][1],"--policy-scope",KEY]
            pub=cli(catalog,"admitted",args,name + " original 04 independent reconciliation and publication")
            assert pub["reconciled_fills"]==1
            report=pub["history"]["performance"]
            assert report["closing_nav"] == expected[0] and report["source_ledger_id"] == last["ledger_id"]
            flags = ["--source-run-id", run_id, "--as-of", pub["feedback"]["available_at"]]
            feedback=cli(catalog,"feedback",["--state-dir",state,"inspect",*flags],
                         name + " original 04 to 02 target binding")
            assert receipt["research_packet"]["target_id"] in json.dumps(feedback)
            common = [*flags, "--strategy-id", feedback["strategy_id"], "--report-id", report["report_id"],
                      "--policy-id", receipt["policy_id"], "--target-set-sha256", feedback["target_set_sha256"]]
            for consumer in ("01", "02"):
                received = cli(catalog,"feedback",["--state-dir",state,"receive",*common,"--consumer",consumer],
                               name + " native feedback receipt " + consumer)
                assert received["consumer"] == consumer
            summaries[name]={"run_id":run_id,"nav_usd":expected[0],"shares":expected[1],"debit":expected[2],
                             "report_id":report["report_id"]}
        for _ in range(2):
            with server(catalog,state) as origin:
                for name, summary in summaries.items():
                    page=http(origin,"/apps/web/admitted-research-history",run_id=summary["run_id"]).decode()
                    assert "admitted-physical-option" in page
                    assert ("确认行权并交割" if name=="exercised" else "确认不行权") in page
                assert "实物结算期权历史模拟" in http(origin,"/apps/web/user-config").decode()
        CHECKS.append("original Portal history renders both physical terminals after two restarts")
        store.mutate("withdraw", KEY, policy["config_id"], "local_api", active_id=policy["config_id"], confirmed=True)
        cli(catalog,"replay",start_args("exercised"),"withdrawal prevents new replay",reason="POLICY_NOT_AVAILABLE")
        cli(catalog,"replay",["--policy-db",db,"read","--run-id",summaries["exercised"]["run_id"]],
            "original admission remains readable at its original policy time after withdrawal")
        with sqlite3.connect(db.as_uri()+"?mode=ro",uri=True) as connection:
            assert connection.execute("SELECT count(*) FROM replay_admissions").fetchone() == (2,)
            assert connection.execute("SELECT count(*) FROM portfolio_events").fetchone() == (8,)
        assert digest(default_db.read_bytes()) == initial and json.loads(formal.read_bytes())["packets"] == {}
        CHECKS.append("default account and empty registry preserved")
    print(json.dumps({"status":"passed","checked_at":datetime.now(timezone.utc).isoformat(),"checks":CHECKS,
                      "isolated_replays":summaries,"formal_admissions":0,"broker_calls":0},ensure_ascii=False,indent=2))


if __name__ == "__main__":
    if len(sys.argv)>1 and sys.argv[1]=="child":
        child(*sys.argv[2:])
    else:
        actual()
