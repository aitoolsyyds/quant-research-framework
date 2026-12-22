"""Isolated authority adapter for tests. Never imported by the application."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
LANES = HERE.parent.parent.relative_to(PROJECT)
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
DOMAIN = PORTAL / "domains/user_config"
WAVE15 = PROJECT / LANES / "assets/wave15"
SCOPE = "managed_etf_historical_paper_only"
TEST = "isolated_test_record"


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(obj):
    return sha256(canonical(obj)).hexdigest()


def timestamp(value):
    return value.isoformat().replace("+00:00", "Z")


def instant(text):
    return datetime.fromisoformat(text)


def before(text, seconds):
    return timestamp(instant(text) - timedelta(seconds=seconds))


def source_data(mode):
    control = json.loads((WAVE15 / "fixtures/positive.json").read_bytes())
    captured = json.loads((WAVE15 / "verified_02/positive_02.json").read_bytes())
    spans = control["cuts"]
    decisions = control["decisions"]
    asset = captured["selected_security"]
    if mode == "one-period":
        asset = control["members"][1]["security_id"]
        spans, decisions = spans[:2], decisions[:1]
    version = {name: "isolated-2022-fixture-" + name for name in
               ("calendar", "membership", "ratings", "targets", "quotes", "marks", "dividends")}
    members = [{"security_id": row["security_id"], "asset_class": row["asset_class"],
                "listing_mic": row["listing_mic"], "unit": row["unit"], "currency": row["currency"],
                "effective_at": row["valid_from"], "expires_at": row["valid_until"],
                "observed_at": row["valid_from"], "received_at": row["qualification_received_at"],
                "source_version": version["membership"]} for row in control["members"]]
    quotes = []
    for row, at in zip(control["quotes"], spans[:2], strict=True):
        quotes.append({"security_id": asset, "execution_at": at, "observed_at": row["observed_at"],
                       "received_at": row["received_at"], "expires_at": row["valid_until"],
                       "withdrawn_at": None, "withdrawal_received_at": None, "venue": "ARCX",
                       "currency": "USD", "unit": "one_fund_share", "raw_share_factor":"1",
                       "source_version": version["quotes"],
                       "bid": row["bid"], "ask": row["ask"], "bid_shares": str(row["bid_shares"]),
                       "ask_shares": str(row["ask_shares"])})
    open_grid = [{asset: "100.00"}, {asset: "101.00"}, {}] if mode != "one-period" else [{asset: "100.00"}]
    close_grid = [{asset: "101.00"}, {}, {}] if mode != "one-period" else [{asset: "101.00"}]
    marks = {}
    for opening, closing, opens, closes in zip(spans[:-1], spans[1:], open_grid, close_grid, strict=True):
        for at, grid in ((opening, opens), (closing, closes)):
            for name, price in grid.items():
                marks[name, at] = {"security_id": name, "as_of": at, "observed_at": before(at, 60),
                                  "received_at": before(at, 50), "price": price, "basis": "vendor_split_normalized",
                                  "currency": "USD", "unit": "one_fund_share", "raw_share_factor":"1",
                                  "source_version": version["marks"]}
    sessions = [{"session_date": at[:10], "open_at": at[:10]+"T13:30:00Z",
                 "close_at": at[:10]+"T20:00:00Z", "observed_at": "2022-06-01T00:00:00Z",
                 "received_at": "2022-06-01T00:01:00Z", "source_version": version["calendar"]} for at in spans]
    dividends, schedules = [], []
    if mode != "one-period":
        event = {"event_id": f"{asset}:CASH_DISTRIBUTION:{spans[1][:10]}", "security_id": asset,
                 "ex_at": spans[1], "pay_at": spans[-1], "cash_per_unit": control["cash_distribution"]["cash_per_unit"]}
        proof = {"event_id": event["event_id"], "issuer_terms": event, "source_terms_sha256": digest(event),
                 "observed_at": "2022-06-14T19:00:00Z", "received_at": "2022-06-14T20:00:00Z",
                 "source_version": version["dividends"]}
        dividends.append(proof)
        schedules.append({**event, "evidence_sha256": digest(proof)})

    outcomes = {
        "mixed-stock": lambda: members[1].update(asset_class="COMMON_STOCK"),
        "late-membership": lambda: members[0].update(received_at=spans[0]),
        "late-quote": lambda: quotes[0].update(received_at=spans[0]),
        "missing-quote-time": lambda: quotes[0].update(received_at=None),
        "withdrawn": lambda: quotes[0].update(withdrawn_at=before(spans[0], 10), withdrawal_received_at=before(spans[0], 5)),
        "expired": lambda: quotes[0].update(expires_at=spans[0]),
        "shares": lambda: quotes[0].update(ask_shares="8"),
        "route": lambda: quotes[0].update(venue="XNAS"),
        "price": lambda: quotes[0].update(ask="100.01"),
        "bad-share-basis": lambda: quotes[0].update(raw_share_factor="2"),
        "wrong-session": lambda: sessions[0].update(open_at=spans[0][:10]+"T13:31:00Z"),
        "late-mark": lambda: next(iter(marks.values())).update(received_at="2022-06-17T14:00:00Z"),
    }
    if change := outcomes.get(mode):
        change()
    receipts, periods = [], []
    strategy = "ETF-ISOLATED-TEST:" + mode
    for i, (open_at, close_at, decision) in enumerate(zip(spans[:-1], spans[1:], decisions, strict=True)):
        target = deepcopy(captured["targets"][i]["target"])
        if target["positions"]:
            target["positions"][0]["security_id"] = asset
        target["strategy_id"] = strategy
        if mode == "wrong-clock" and i == 0:
            target["earliest_execution_at"] = timestamp(instant(open_at) + timedelta(seconds=1))
        value = {"status": "TARGET", "target": target, "target_id": digest(target)}
        receipts.append({"target_id": value["target_id"], "publisher": "02", "observed_at": decision,
                         "received_at": open_at if mode=="late-target" else timestamp(instant(decision) + timedelta(seconds=1)),
                         "source_version": version["targets"],
                         "ratings": [{"security_id": row["security_id"], "score": row["score"],
                                      "definition_version": target["definition_version"],
                                      "input_received_at": before(decision, 120), "observed_at": before(decision, 90),
                                      "received_at": open_at if mode == "late-rating" else before(decision, 60),
                                      "source_version": version["ratings"]} for row in target["positions"]]})
        periods.append({"open_at":open_at,"close_at":close_at,"open_prices":open_grid[i],"close_prices":close_grid[i],
                        "cash_per_unit":{key:"0" for key in close_grid[i]},"target":value})
    evidence = {"schema":"03.etf_historical_evidence.v1","source_versions":version,"members":members,"quotes":quotes,
                "marks":list(marks.values()),"dividends":dividends,"target_receipts":receipts,"sessions":sessions}
    source = digest(evidence)
    for period in periods:
        period["open_ref"] = digest([source,period["open_at"],period["open_prices"]])
        period["close_ref"] = digest([source,period["close_at"],period["close_prices"],source])
    config = {"scope":"historical_research_only","asset_class":"ETF","currency":"USD","account_id":"V12-LOCAL-SIMULATION",
              "strategy_id":strategy,"starting_cash":"1000.00","effective_at":"2022-06-01T00:00:00Z",
              "matching":"modeled_complete_fill_at_observed_open","price_basis":"vendor_split_normalized",
              "fee_bps":25,"max_positions":2,"etf_model_terms":{"share_unit":"one_fund_share","share_increment":"1"}}
    return {"config":config,"periods":periods,"source_bindings":{"sha256":source},
            "research_report_sha256":source,"dividend_events":schedules}, evidence


def setup(root, database):
    sys.path.insert(0, str(root / PORTAL))
    from domains.user_config.store import SimulationPolicies, document

    settings = {"budget":"1000.00","currency":"USD","risk_preference":"isolation test only",
                "max_order_qty":"15","max_positions":2,"max_position_pct":"100","max_gross_exposure_pct":"100",
                "max_drawdown_pct":"20","limit_action":"block_new","drawdown_action":"block_new"}
    store = SimulationPolicies(database)
    store.initialize()
    draft = store.mutate("draft","etf","","isolated_test", settings=settings)
    active = store.mutate("activate","etf",draft["config_id"],"isolated_test",
                          draft_id=draft["config_id"],draft_hash=document(draft)[1],confirmed=True)
    output = root / LANES / "assets/wave16/test_only_sources"
    output.mkdir(parents=True)
    def write(body, name):
        file=output/name
        file.write_bytes(canonical(body))
        return {"path":str(file.relative_to(root)),"sha256":digest(body)}

    cases = ("three-periods","one-period","mixed-stock","late-membership","late-rating","late-quote","missing-quote-time",
             "withdrawn","expired","shares","route","price","late-mark","wrong-clock","wrong-policy","missing-approval",
             "bad-share-basis","wrong-session","late-target")
    registry = {"schema":"03.etf_historical_registry.v1","packets":{}}
    sources = {}
    now = datetime.now(timezone.utc)
    for case in cases:
        packet, evidence = source_data(case)
        packet_ref = write(packet,case+"_packet.json")
        evidence_ref = write(evidence,case+"_evidence.json")
        terms = {"scope":SCOPE,"live_order_authority":False,"packet_sha256":packet_ref["sha256"],
                 "evidence_sha256":evidence_ref["sha256"],"policy_id":active["config_id"],
                 "policy_sha256":document(active)[1] if case != "wrong-policy" else "0"*64,
                 "capital_limit":"600" if case=="one-period" else "1000",
                 "effective_at":timestamp(now),"expires_at":timestamp(now+timedelta(days=1)),
                 "strategy_id":packet["config"]["strategy_id"],"fee_bps":25,"share_increment":"1","venues":["ARCX"]}
        record = {"scope":SCOPE,"record_id":"synthetic-adapter-"+case,
                  "live_order_authority":False,"recorded_at":timestamp(now),"kind":TEST,
                  "decision":"no_decision" if case=="missing-approval" else "approve",
                  "approved_terms_sha256":document(terms)[1]}
        receipt = write(record,case+"_test_receipt.json")
        approval = write({"authority_receipt":receipt,"authority_record_id":record["record_id"],"terms":terms},
                         case+"_test_approval.json")
        registry["packets"][packet_ref["sha256"]]={"approval":approval,"packet":packet_ref,"evidence":evidence_ref}
        sources[case] = packet_ref
    catalog = root/DOMAIN/"etf_research_packets.json"
    previous = sha256(catalog.read_bytes()).hexdigest()
    catalog.write_bytes(canonical(registry))
    implementation = root/DOMAIN/"etf_research.py"
    implementation.write_text(implementation.read_text().replace(previous,digest(registry))
                              .replace('"verified_user_record"',f'"{TEST}"'))
    print(json.dumps({"cases":sources,"active_test_policy":active,"test_registry_sha256":digest(registry),
                      "policy_in_actual_project":False}))


if __name__=="__main__":
    root, db = map(Path,sys.argv[1:])
    assert root.resolve().is_relative_to(HERE) and db.resolve().is_relative_to(HERE)
    setup(root,db)
