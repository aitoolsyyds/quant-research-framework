"""Use the real isolated 03/04 artifacts through the original loopback Portal route."""

import argparse
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from unittest.mock import patch
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
OVERLAY = HERE / "overlay"
SOURCES = HERE.parent / "managed_open_sources_increment_integration"
sys.path.insert(0, str(ENGINE))
from domains import historical_performance as history
from domains.data_support import close_batches
from domains.historical_performance import close_reports as original, managed_batch_close
from domains.user_config import managed_close as native, managed_increment, managed_open_sources, replay
from performance import document, instant, timestamp
from serve import PortalHandler


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def dump(path, body):
    path.write_text(json.dumps(body, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def before(value):
    return timestamp((instant(value) - timedelta(microseconds=1)).isoformat())


def hashes(root):
    return {str(file.relative_to(root)): digest(file) for file in root.rglob("*.sqlite3")}


def load_candidate():
    path = OVERLAY / "domains/historical_performance/close_reports.py"
    spec = spec_from_file_location("domains.historical_performance._ioc_display_candidate", path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def original_http(state, module, static_root):
    handler = partial(PortalHandler, state_dir=state, directory=static_root)
    route = nullcontext() if module is original else patch.object(history, "close_reports", module)
    with (route,
          ThreadingHTTPServer(("127.0.0.1", 0), handler) as server):
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_port}"
            http = build_opener(ProxyHandler({}))
            yield lambda path: http.open(base + path, timeout=12)
        finally:
            server.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive()


def query(http, result, reported):
    row = result["portal_reopened"]["at_report_registration"]
    args = urlencode(dict(period="day", date=row["date"], reported_at=reported,
                          managed_run=result["run_id"], strategy=row["strategy"]))
    with http("/api/research-close?" + args) as response:
        assert response.status == 200
        return json.load(response)


def unchanged(value, canonical, *, includes_closing_portfolio):
    extras = {"opening_execution"}
    if includes_closing_portfolio:
        row = canonical["managed_close"]
        report = canonical["original_report"]
        close = value["closing_portfolio"]
        extras.add("closing_portfolio")
        for key in ("account_id", "scope", "strategy_id", "policy_id", "policy_sha256", "ledger_snapshot_id",
                    "event_upper_seq", "cash", "fees_to_date"):
            assert close[key] == row[key], key
        for key in ("report_id", "ledger_snapshot_sha256", "valuation_as_of", "currency"):
            assert close[key] == report[key], key
        assert close["run_id"] == row["source_run_id"]
        assert close["nav"] == report["closing_nav"]
        assert {item["instrument_id"]: item["quantity"] for item in close["positions"]} == row["positions"]
        market_value = sum(Decimal(item["quantity"]) * Decimal(item["mark"]) for item in close["positions"])
        assert Decimal(close["cash"]) + market_value == Decimal(close["nav"])
    assert {k: v for k, v in value.items() if k not in extras} == canonical
    assert document(value["original_report"]) == document(canonical["original_report"])
    assert value["managed_close"] == canonical["managed_close"]


def test_revision(state, result, http):
    first = result["portal_reopened"]["at_report_registration"]
    row = first["managed_close"]
    asset, = row["positions"]
    session = row["session_date"]
    cutoff = timestamp((instant(row["registered_at"]) + timedelta(seconds=1)).isoformat())
    assert instant(cutoff) < datetime.now(timezone.utc)
    real_quote = close_batches.valuation_marks

    def revised_quotes(quote_state, *, day, as_of):
        if day != session or as_of != cutoff:
            return real_quote(quote_state, day=day, as_of=as_of)
        out = deepcopy(real_quote(quote_state, day=day, as_of=row["quote_cutoff"]))
        mark = str(Decimal(out["marks"][asset]) + Decimal("1"))
        out["marks"][asset] = mark
        out["known_as_of"] = cutoff
        quote = out["provenance"][asset]
        quote.update(revision=quote["revision"] + 1, revision_source_received_at=cutoff, registered_at=cutoff,
                     mark_sha256=document([asset, day, close_batches.authority()["valuation_basis"], mark])[1])
        return out

    with patch.object(close_batches, "valuation_marks", revised_quotes):
        revised = managed_batch_close.publish(state, row["source_id"], result["run_id"], session, cutoff, isolated=True)
        assert revised["revision"] == 2 and revised["supersedes"] == row["receipt_id"]
        old = query(http, result, before(revised["registered_at"]))
        new = query(http, result, revised["registered_at"])
        reopened = query(http, result, row["registered_at"])
        for value in (old, reopened):
            assert value["managed_close"] == row and value["original_report"] == first["original_report"]
        assert new["original_report"] != first["original_report"] and new["managed_close"] == revised
        assert reopened["opening_execution"] == old["opening_execution"] == new["opening_execution"]
        assert old["ledger_snapshot_id"] == new["ledger_snapshot_id"]
        assert new["original_report"]["report_id"] == revised["report"]["report_id"]
        if "closing_portfolio" in old:
            assert reopened["closing_portfolio"] == old["closing_portfolio"]
            previous_position, = old["closing_portfolio"]["positions"]
            revised_position, = new["closing_portfolio"]["positions"]
            assert revised_position["quantity"] == previous_position["quantity"]
            assert Decimal(revised_position["mark"]) - Decimal(previous_position["mark"]) == 1
        assert managed_batch_close.publish(state, row["source_id"], result["run_id"], session,
                                           cutoff, isolated=True) == revised
    return {"before_revision": old["original_report"]["report_id"], "at_revision": new["original_report"]["report_id"],
            "opening_event_same": True, "native_ledger_same": True, "revision_same_payload_reused": True}


def test_next_position_read(state, result, ready, scope, first_target):
    run = result["run_id"]
    approval = scope["runs"][run]
    calendar = native.sessions(scope["calendar"], include_previous=True)
    days = list(calendar)
    session = days[days.index(ready["date"]) + 1]
    opening = managed_increment.session_open(scope["calendar"], session)
    store = replay.shared_store(state / "policies.sqlite3")
    with store.transaction() as db:
        config, _, chain, _ = native.context(store, db, run, approval["policy_id"], approval, calendar)
        previous = chain[-1]
        assert previous["ledger_id"] == ready["ledger_snapshot_id"]
        assert previous["event_upper_seq"] == ready["ledger_event_upper_seq"]
        assert previous["positions"] == ready["managed_close"]["positions"] == result["03_native_open_event"]["positions"]
        target = first_target | {"session_date": session, "decision_at": before(opening),
                                "expected_ledger_id": previous["ledger_id"],
                                "expected_event_upper_seq": previous["event_upper_seq"]}

        def read_book(selection):
            return managed_open_sources.context_before_target(store, db, run, session, selection, approval, calendar)

        rejections = {}
        for condition, overrides, expected in (
            ("first_day_ledger", {key: first_target[key] for key in ("expected_ledger_id", "expected_event_upper_seq")},
             "OPEN_INPUT_STALE_OR_WRONG_BOOK"),
            ("before_previous_book_arrival", {"decision_at": before(previous["recorded_at"])},
             "OPEN_INPUT_BOOK_NOT_YET_VISIBLE"),
        ):
            try:
                read_book(target | overrides)
            except ValueError as error:
                assert str(error) == expected, error
                rejections[condition] = expected
            else:
                raise AssertionError(f"accepted invalid previous book: {condition}")

        if instant(previous["recorded_at"]) >= instant(opening):
            return {"session": session, "status": "missed_next_open", "next_open_utc": opening,
                    "previous_book_received_at": previous["recorded_at"], "rejected_bindings": rejections,
                    "submitted_orders": 0}

        security, = target["weights"]
        securities, policy = read_book(target)
        assert securities == {security}
        # Exercise the original sizing code. This next opening quote is an isolated scenario.
        price = "458.57"
        scenario = target | {"price_limits": {security: {"buy_cap": price, "sell_floor": price}}}
        market = {"quotes": {security: {"raw_open": price, "executable_quantity": "10"}}}
        order, _ = managed_increment.simulate(run, document(scenario)[1], scenario, market, policy, config,
                                               previous, opening, opening, Decimal(ready["original_report"]["closing_nav"]))
        (next_order,) = order["opening_orders"]
        first_order, = result["03_native_open_event"]["opening_orders"]
        quantity = previous["positions"].get(security, "0")
        assert first_order["requested_quantity"] == "4" and quantity == first_order["filled_quantity"]
        assert (next_order["side"], next_order["requested_quantity"]) == ("sell" if quantity == "2" else "buy", "1")
        assert order["positions"] == {security: "1"} and order["previous_ledger_id"] == previous["ledger_id"]
    return {"session": session, "status": "read_actual_book", "actual_previous_quantity": quantity, "first_requested_quantity": "4",
            "previous_cash": previous["cash"], "previous_ledger_id": previous["ledger_id"],
            "previous_event_upper_seq": previous["event_upper_seq"], "next_scenario_open_price": price,
            "next_order": next_order, "rejected_bindings": rejections, "submitted_orders": 0}


def test_case(module, static_root, directory, name, *, revise=False):
    source = SOURCES / name
    state = directory / name
    baseline = hashes(source / "intake/state")
    shutil.copytree(source / "intake/state", state)
    result = read(source / "RESULT.json")
    registry = source / "intake/combined-registry.json"
    before_query_books = hashes(state)
    with (patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=digest(registry),
                         REGISTRY_STATE=state / "policies.sqlite3", REGISTRY_RELEASES=state / "registry-releases",
                         REGISTRY_TRUSTED_HEAD_SHA=None),
          patch.object(managed_open_sources, "CONTROL_DIR", SOURCES),
          patch.object(managed_increment, "CONTROL_DIR", SOURCES),
          original_http(state, module, static_root) as http):
        expected = result["portal_reopened"]["at_report_registration"]
        registered = expected["managed_close"]["registered_at"]
        hidden = query(http, result, before(registered))
        ready = query(http, result, registered)
        assert hidden["phase"] == "pending" and hidden["metrics"] is None and "opening_execution" not in hidden
        assert hidden == result["portal_reopened"]["before_report_registration"]
        unchanged(ready, expected, includes_closing_portfolio=module is original)
        event = result["03_native_open_event"]
        if event.get("opening_orders"):
            item, = ready["opening_execution"]
            assert item["opening_orders"] == event["opening_orders"] == result["03_execution"]["receipt"]["opening_orders"]
            assert item["event_upper_seq"] == event["event_upper_seq"] == ready["ledger_event_upper_seq"] - 1
            assert item["ledger_snapshot_id"] == event["ledger_id"]
            assert item["as_of"] == event["as_of"] and item["recorded_at"] == event["recorded_at"]
            assert item["target_id"] == event["target_id"]
            # The original 03 event clock bounds the projection even when this helper is called directly.
            assert module.opening_execution(state, result["run_id"], ready["managed_close"],
                                            before(item["recorded_at"])) == []
        else:
            assert "opening_execution" not in ready
        with http("/apps/web/research-close.js") as response:
            assert response.read() == (static_root / "apps/web/research-close.js").read_bytes()
        following = None
        if module is original and name in {"pipeline-ioc-partial-jxzo4kai", "pipeline-ioc-zero-capacity-dmjeklds"}:
            following = test_next_position_read(state, result, ready, read(registry), read(source / "intake/02-target.json"))
        assert hashes(state) == before_query_books
        revision = test_revision(state, result, http) if revise else None
    assert hashes(source / "intake/state") == baseline
    return ready, {"unmodified_source_databases": True, "unmodified_databases_during_get": True,
                   "old_fields_and_hashes_match": True, "no_ioc_before_publication": True,
                   "case_has_ioc": bool(ready.get("opening_execution")),
                   "same_ledger_closing_portfolio": "closing_portfolio" in ready, "revision": revision,
                   "next_position_read": following}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canonical", action="store_true", help="Load the existing Portal module and serve its actual JS.")
    parser.add_argument("--output", type=Path, help="A new evidence directory under this candidate.")
    parser.add_argument("--rejection-evidence", type=Path, help="Original HTTP readback from the separately verified risk refusal.")
    arguments = parser.parse_args()
    if arguments.canonical and arguments.output is None:
        parser.error("--canonical requires a new --output directory.")
    output = arguments.output.resolve() if arguments.output else HERE
    if arguments.output:
        if not output.is_relative_to(HERE) or output.exists():
            parser.error("--output must be a new directory under this candidate.")
        output.mkdir()
    elif (HERE / "VERIFICATION.json").exists():
        parser.error("Existing evidence is preserved. Choose a new --output directory.")
    module = original if arguments.canonical else load_candidate()
    static_root = ENGINE.resolve() if arguments.canonical else OVERLAY
    js_path = static_root / "apps/web/research-close.js"
    protected = {name: digest(ENGINE / name) for name in (
        "domains/historical_performance/close_reports.py", "apps/web/research-close.js",
        "domains/user_config/managed_increment.py",
    )}
    with TemporaryDirectory(prefix="ioc-history-verify-", dir=output) as directory:
        root, cases = Path(directory), {}
        for label, source in (
            ("partial", "pipeline-ioc-partial-jxzo4kai"),
            ("zero_capacity", "pipeline-ioc-zero-capacity-dmjeklds"),
            ("price_limit", "pipeline-ioc-price-limit-j4nls2ds"),
            ("legacy", "pipeline-3pkv5lk2"),
        ):
            response, cases[label] = test_case(module, static_root, root, source, revise=label == "partial")
            dump(root / f"{label}.json", response)
        dump(root / "cash_reserve_orders.json",
             read(SOURCES / "pipeline-ioc-partial-jxzo4kai/RESULT.json")["cash_reserve_after_partial_sell"]["opening_orders"])
        ui_command = ["node", str(HERE / "verify_ui.cjs"), str(root), str(js_path)]
        if arguments.rejection_evidence:
            ui_command.append(str(arguments.rejection_evidence.resolve()))
        ui = subprocess.run(ui_command, capture_output=True, text=True)
        assert ui.returncode == 0, ui.stderr
        assert protected == {name: digest(ENGINE / name) for name in protected}
        proof = {"status": "PASS_ORIGINAL_03_04_PORTAL_IOC_DISPLAY_ISOLATED", "cases": cases,
                 "dom": json.loads(ui.stdout), "canonical_files_unchanged": protected,
                 "input_mode": "canonical" if arguments.canonical else "overlay",
                 "route_module": {"path": str(Path(module.__file__).resolve()), "sha256": digest(Path(module.__file__))},
                 "static_js": {"path": str(js_path), "sha256": digest(js_path)},
                 "external_requests": 0, "formal_writes": 0, "user_api_credentials": 0}
        dump(output / "HTTP_PARTIAL_READBACK.json", read(root / "partial.json"))
        dump(output / "VERIFICATION.json", proof)
        print(json.dumps(proof, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
