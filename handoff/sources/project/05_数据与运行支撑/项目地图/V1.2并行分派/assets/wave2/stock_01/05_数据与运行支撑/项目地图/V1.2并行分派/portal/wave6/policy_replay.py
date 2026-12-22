"""Admit a bound historical 03 replay using the current local Portal policy."""
import argparse
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, DecimalException
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import sqlite3
import sys
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
sys.path[:0] = [str(NATIVE), str(HERE.parent)]
import historical_portfolio as engine
from performance import document, instant


API = "/api/user-config/effective"
ACCOUNT = "V12-LOCAL-SIMULATION"
MODE = "paper_simulation"
NATIVE_STRATEGY = {"value": "fixture:V1.2_02_BOUND_HISTORICAL_SELECTION_FIXTURE_1:Mom12m"}
FIELDS = ("max_order_qty", "max_position_pct", "max_gross_exposure_pct", "max_drawdown_pct")
ZERO = Decimal(0)
HUNDRED = Decimal(100)


@dataclass
class Rejected(ValueError):
    code: str
    evidence: dict = field(default_factory=dict)

    def __str__(self):
        return self.code


def require(ok, code, **evidence):
    if not ok:
        raise Rejected(code, evidence)


def now():
    return datetime.now(timezone.utc)


def fetched_policy(port, strategy):
    require(type(port) is int and 0 < port < 65536, "INVALID_LOCAL_PORT")
    require(strategy in NATIVE_STRATEGY, "UNSUPPORTED_STRATEGY_SCOPE", strategy=strategy)
    connection = HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request("GET", API + "?" + urlencode({"strategy": strategy}))
        response = connection.getresponse()
        raw = response.read(65537)
        require(len(raw) <= 65536, "POLICY_RESPONSE_TOO_LARGE")
        body = json.loads(raw)
        status = response.status
    except (OSError, HTTPException, json.JSONDecodeError, UnicodeError) as exc:
        raise Rejected("LOCAL_POLICY_UNAVAILABLE", {"reason": type(exc).__name__}) from exc
    finally:
        connection.close()
    require(status == 200 and body.get("status") == "effective", "POLICY_NOT_AVAILABLE",
            http_status=status, policy_status=body.get("status", body.get("error")))
    policy = body.get("configuration")
    require(isinstance(policy, dict) and policy.get("account_id") == ACCOUNT and policy.get("mode") == MODE
            and policy.get("strategy_id") == strategy and policy.get("currency") == "USD"
            and policy.get("status") == "effective" and policy.get("config_id") and policy.get("draft_id")
            and policy.get("confirmation", {}).get("draft_sha256"), "POLICY_SCOPE_OR_CONFIRMATION_INVALID")
    read_at = now()
    require(instant(policy["effective_at"]) <= read_at, "POLICY_NOT_YET_EFFECTIVE")
    require(not policy.get("expires_at") or read_at < instant(policy["expires_at"]), "POLICY_EXPIRED_AT_ADMISSION")
    return policy, read_at.isoformat()


def bind(packet, policy, strategy, capital):
    config = packet["config"]
    require(config["scope"] == engine.SCOPE and config["currency"] == "USD"
            and config["strategy_id"] == NATIVE_STRATEGY[strategy], "PACKET_SCOPE_MISMATCH")
    unsupported = {key: policy.get(key) for key in ("limit_action", "drawdown_action")
                   if policy.get(key) != "block_new"}
    require(not unsupported, "UNSUPPORTED_RISK_ACTION", fields=unsupported)
    require(type(policy.get("max_positions")) is int and policy["max_positions"] >= 0,
            "POLICY_POSITION_LIMIT_INVALID")
    require(all(key in policy and policy[key] is not None for key in FIELDS), "POLICY_LIMITS_MISSING")
    limits = {key: engine.decimal(policy[key]) for key in FIELDS}
    budget = engine.decimal(policy["budget"])
    starting = engine.decimal(capital) if capital is not None else budget
    require(starting > 0 and starting == engine.dollars(starting), "SIMULATION_CAPITAL_REQUIRES_USD_CENTS")
    require(starting <= budget, "BUDGET_EXCEEDED", requested=str(starting), budget=str(budget))
    bound = deepcopy(packet)
    # The native effective_at is the sealed historical strategy recipe date.
    # The Portal policy retains its separate, actual admission-time clock.
    bound["config"].update(starting_cash=str(engine.dollars(starting)), max_positions=policy["max_positions"],
                           portal_policy={"config_id": policy["config_id"], "sha256": document(policy)[1],
                                          "configuration": policy,
                                          "risk_mode": "all_or_nothing_observed_event_replay"})
    return bound, limits


def audit(events, limits, position_limit):
    maximum = {name: ZERO for name in FIELDS}
    max_positions = 0
    peak = ZERO
    for event in events:
        seq = event["event_upper_seq"]
        market = {name: Decimal(event["positions"][name]) * Decimal(event["marks"][name])
                  for name in event["positions"]}
        for fill in event.get("fills", []):
            count = Decimal(fill["quantity"])
            field = "max_order_qty"
            require(count <= limits[field], "ORDER_QUANTITY_LIMIT_EXCEEDED", seq=seq, side=fill["side"],
                    security_id=fill["security_id"], observed=str(count), limit=str(limits[field]))
            maximum[field] = max(maximum[field], count)
        max_positions = max(max_positions, len(market))
        require(len(market) <= position_limit, "OBSERVED_POSITION_LIMIT_EXCEEDED", seq=seq,
                observed=len(market), limit=position_limit)
        nav = Decimal(event["nav_exact"])
        require(nav > 0, "RISK_NAV_UNAVAILABLE", seq=seq)
        peak = max(peak, nav)
        exposures = {
            "max_position_pct": (max(market.values(), default=ZERO) * HUNDRED, nav, "POSITION_CONCENTRATION_EXCEEDED"),
            "max_gross_exposure_pct": (sum(market.values(), ZERO) * HUNDRED, nav, "GROSS_EXPOSURE_EXCEEDED"),
            "max_drawdown_pct": ((peak - nav) * HUNDRED, peak, "DRAWDOWN_LIMIT_EXCEEDED"),
        }
        for key, (numerator, denominator, code) in exposures.items():
            observed = numerator / denominator
            maximum[key] = max(maximum[key], observed)
            require(numerator <= limits[key] * denominator, code, seq=seq, kind=event["kind"],
                    observed_pct=str(observed), limit_pct=str(limits[key]))
    return {"observations": len(events), "max_positions": max_positions,
            "observed_maximum": {key: str(value) for key, value in maximum.items()}}


def admit(port, strategy, packet, destination, capital=None):
    destination = warehouse(destination)
    if destination.exists():
        with closing(sqlite3.connect(destination.as_uri() + "?mode=ro", uri=True)) as db:
            known = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='portfolio_runs'").fetchone()
            require(known, "DESTINATION_NOT_A_BOUND_RESEARCH_LEDGER")
            for (raw,) in db.execute("SELECT config FROM portfolio_runs"):
                prior = json.loads(raw)
                binding = prior.get("portal_policy", {})
                require(binding.get("configuration") and document(binding["configuration"])[1] == binding.get("sha256"),
                        "DESTINATION_NOT_A_BOUND_RESEARCH_LEDGER")
    policy, observed_at = fetched_policy(port, strategy)
    candidate, limits = bind(packet, policy, strategy, capital)
    try:
        events = engine.events_for(candidate)
    except ValueError as exc:
        raise Rejected(str(exc), {"entry": "03.historical_portfolio.events_for",
                                  "bound_max_positions": candidate["config"]["max_positions"]}) from exc
    tested = audit(events, limits, candidate["config"]["max_positions"])
    try:
        latest, admission_at = fetched_policy(port, strategy)
    except Rejected as exc:
        raise Rejected("POLICY_CHANGED_BEFORE_ADMISSION", {"cause": exc.code, **exc.evidence}) from exc
    require(document(latest)[1] == document(policy)[1], "POLICY_CHANGED_BEFORE_ADMISSION",
            prepared_version=policy["config_id"], observed_version=latest["config_id"])
    book = engine.persist(destination, candidate)
    require(book["events"] == events and book["config"] == candidate["config"], "NATIVE_REPLAY_CHANGED")
    return {"status": "accepted", "observed_policy_at": observed_at, "admission_check_at": admission_at,
            "risk_audit": tested, "book": book}


def warehouse(path):
    path = Path(path).resolve()
    require(path.is_relative_to(HERE) and path != HERE, "LEDGER_MUST_BE_INSIDE_WAVE6")
    require(not path.exists() or path.stat().st_nlink == 1, "SHARED_LEDGER_FILE_REJECTED")
    return path


def read_pinned(ledger, run_id):
    book = engine.load_book(warehouse(ledger), run_id)
    binding = book["config"].get("portal_policy", {})
    require(binding.get("configuration") and document(binding["configuration"])[1] == binding.get("sha256")
            and book["config"]["starting_cash"] == book["events"][0]["cash"], "PINNED_POLICY_BINDING_MISMATCH")
    return book


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    start = commands.add_parser("start")
    start.add_argument("--portal-port", type=int, required=True)
    start.add_argument("--strategy", required=True)
    start.add_argument("--packet", type=Path, required=True)
    start.add_argument("--packet-sha256", required=True)
    start.add_argument("--ledger", type=Path, required=True)
    start.add_argument("--capital")
    read = commands.add_parser("read")
    read.add_argument("--ledger", type=Path, required=True)
    read.add_argument("--run-id", required=True)
    args = cli.parse_args()
    try:
        if args.action == "start":
            raw = args.packet.read_bytes()
            require(sha256(raw).hexdigest() == args.packet_sha256, "PACKET_SHA256_MISMATCH")
            result = admit(args.portal_port, args.strategy, json.loads(raw), warehouse(args.ledger), args.capital)
        else:
            result = read_pinned(args.ledger, args.run_id)
    except Rejected as error:
        print(json.dumps({"status": "rejected", "reason": error.code, "evidence": error.evidence}, ensure_ascii=False))
        raise SystemExit(2)
    except (OSError, ValueError, DecimalException, sqlite3.Error, TypeError, KeyError) as error:
        print(json.dumps({"status": "rejected", "reason": "INPUT_OR_NATIVE_ERROR", "evidence": {"error": str(error)}},
                         ensure_ascii=False))
        raise SystemExit(2)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
