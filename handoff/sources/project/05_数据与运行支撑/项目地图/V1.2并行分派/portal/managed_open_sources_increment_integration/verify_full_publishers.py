"""Replay both canonical publishers, the 03 book and the 04 close in one private scope."""
from contextlib import ExitStack
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(ENGINE))
from domains.data_support import close_batches, managed_open_market as market
from domains.historical_performance import managed_close_once, admitted
from domains.user_config import managed_close as native, managed_increment as execute
from domains.user_config import managed_open_sources as intake, managed_open_target as target, managed_opening as opening, replay
from performance import instant


def fixture_module(name, file):
    spec = spec_from_file_location(name, HERE.parent / file)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read(path):
    return json.loads(path.read_bytes())


def write(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, indent=2)
        handle.write("\n")
    return path


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def ref(path):
    return {"path": str(path.relative_to(replay.PROJECT)), "sha256": pin(path)}


def registry_storage(state):
    return patch.multiple(native, REGISTRY_STATE=state / "policies.sqlite3",
                          REGISTRY_RELEASES=state / "registry-releases",
                          REGISTRY_TRUSTED_HEAD_SHA=None)


def portal_read(root, state, registry, close):
    command = [sys.executable, "-B", str(Path(__file__).resolve()), "serve", str(registry), str(state)]
    with (root / "portal_reopen.stderr").open("w") as log:
        server = subprocess.Popen(command, cwd=ENGINE, encoding="utf-8", stdout=subprocess.PIPE, stderr=log)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(server.stdout, selectors.EVENT_READ)
                assert selector.select(timeout=12), "Portal did not start"
                line = server.stdout.readline().strip()
            assert line.startswith("Investment OS: http://127.0.0.1:"), line
            base = line.removeprefix("Investment OS: ").removesuffix("/apps/web/")
            http = build_opener(ProxyHandler({}))
            with http.open(base + "/api/user-config/effective?strategy=value", timeout=10) as reply:
                assert reply.status == 200
                effective = json.load(reply)["configuration"]
            at = close["daily_report"]["registered_at"]
            before = (instant(at) - timedelta(microseconds=1)).isoformat()
            reports = []
            for cutoff in (before, at):
                query = urlencode({"strategy": close["strategy"], "period": "day", "date": close["session_date"],
                                    "managed_run": close["source_run_id"], "reported_at": cutoff})
                with http.open(base + "/api/research-close?" + query, timeout=10) as reply:
                    assert reply.status == 200
                    reports.append(json.load(reply))
        finally:
            if server.poll() is None:
                server.terminate()
            server.communicate(timeout=10)
    assert server.returncode == -signal.SIGTERM
    pending, ready = reports
    assert pending["phase"] == "pending" and pending["metrics"] is None
    assert ready["phase"] == "ready" and ready["ledger_snapshot_id"] == close["native_close"]["ledger_snapshot_id"]
    assert ready["ledger_event_upper_seq"] == close["native_close"]["event_upper_seq"]
    assert ready["original_report"]["report_id"] == close["daily_report"]["report_id"]
    return {"effective_policy": effective, "before_report_registration": pending, "at_report_registration": ready}


def verify(root, *, ioc=False, executable="50", opening_price="100", expected="4", expected_reason="opening_capacity",
           funding_settings=None, target_weight="0.50", buy_cap="100", close_recorded_at=None, quote_path=None):
    two = fixture_module("_canonical_02_fixture", "managed_open_target_publisher_candidate/verify_canonical_publisher.py")
    five = fixture_module("_canonical_05_fixture", "managed_open_market_publisher_candidate/verify_canonical_publisher.py")
    state, source_registry, plan, run, _ = two.setup(
        root / "intake", cap=buy_cap, open_execution_policy=execute.OPEN_IOC if ioc else None,
        funding_settings=funding_settings, target_weight=target_weight)
    session = two.SESSION
    canonical_quotes = ENGINE / "local/data_support/quote_batches.sqlite3"
    quote_path = quote_path or canonical_quotes
    protected = (ENGINE / "local/policies.sqlite3", ENGINE / "local/opportunities.sqlite3", canonical_quotes, quote_path,
                 native.REGISTRY, Path(intake.__file__), Path(target.__file__), Path(market.__file__), Path(execute.__file__))
    original = {str(path): pin(path) for path in protected}
    keys = {role: Ed25519PrivateKey.generate()
            for role in (intake.TARGET, intake.MARKET, target.REVIEW_ROLE, market.SOURCE_ROLE)}
    market_registry = read(five.make_authority(state.parent, source_registry, run, keys))
    market_registry["calendar"] = native.registry()["calendar"]
    full_approval = market_registry["runs"][run]
    publisher_authority = read(replay.PROJECT / full_approval["open_input_publishers"]["path"])
    publisher_authority["publishers"][intake.TARGET]["selection_reviewer"] = {
        "reviewer_id": "fixture-independent-selection-review",
        "public_key": keys[target.REVIEW_ROLE].public_key().public_bytes_raw().hex(),
    }
    full_approval["open_input_publishers"] = ref(write(state.parent / "combined-publishers.json", publisher_authority))
    registry = write(state.parent / "combined-registry.json", market_registry)
    options = {"control_registry": registry, "control_sha": pin(registry)}
    private_clock = instant("2026-12-04T21:00:03Z")
    raw_store = replay.shared_store

    def test_store(path):
        store = raw_store(path)
        assert store.path.is_relative_to(root)
        store.clock = lambda: private_clock
        return store

    with ExitStack() as stack:
        stack.enter_context(registry_storage(state))
        for module in (intake, target, market, opening, execute):
            stack.enter_context(patch.object(module, "CONTROL_DIR", HERE))
        stack.enter_context(patch.object(replay, "shared_store", test_store))
        stack.enter_context(patch.object(replay, "now", lambda: private_clock))
        opening_receipt = opening.admit(state, plan, plan_sha256=pin(plan), approved_registry_path=registry,
                                        registry_sha256=pin(registry))["receipt"]
        stack.enter_context(patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)))
        target_case = root / "target-proof"
        market_case = root / "market-proof"
        target_case.mkdir()
        market_case.mkdir()
        proof = two.packages(target_case, state.parent / "02-target.json", keys[target.REVIEW_ROLE], run)
        private_clock = instant(two.SIGN_AT)
        signed_target = target.publish(state, run, session, proof, keys[intake.TARGET].sign, **options)
        target_id = signed_target["target_id"]
        assert signed_target["status"] == "SIGNED_TARGET"
        private_clock = instant("2026-12-07T14:29:04Z")
        target_intake = intake.register(state, run, session, intake.TARGET, signed_target["envelope"], **options)
        assert target_intake["status"] == "registered"
        market_proof = five.source_case(market_case, run, target_id, keys, "approved", executable=executable,
                                        opening_price=opening_price)
        private_clock = instant(five.SIGN_AT)
        signed_market = market.publish(state, run, session, target_id, market_proof, keys[intake.MARKET].sign, **options)
        assert signed_market["target_receipt_id"] == target_intake["receipt"]["receipt_id"]
        assert signed_market["envelope"]["payload"]["quotes"][two.SECURITY] == {
            "raw_open": opening_price, "executable_quantity": executable,
        }
        private_clock = instant("2026-12-07T14:30:04Z")
        market_intake = intake.register(state, run, session, intake.MARKET, signed_market["envelope"], **options)
        assert market_intake["status"] == "registered"
        private_clock = instant("2026-12-07T14:30:05Z")
        execution = execute.receive(state, run, session, target_id, **options)
        assert execution["status"] == "admitted"
        assert execute.receive(state, run, session, target_id, **options) == {"status": "replayed", "receipt": execution["receipt"]}
    pins = execution["receipt"]["open_input_receipts"]
    assert pins["target_receipt_id"] == target_intake["receipt"]["receipt_id"]
    assert pins["market_receipt_id"] == market_intake["receipt"]["receipt_id"]
    valuation_db = state / "data_support"
    valuation_db.mkdir()
    shutil.copyfile(quote_path, valuation_db / quote_path.name)
    with ExitStack() as stack:
        stack.enter_context(registry_storage(state))
        stack.enter_context(patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)))
        for module in (intake, execute):
            stack.enter_context(patch.object(module, "CONTROL_DIR", HERE))
        if close_recorded_at is not None:
            private_clock = instant(close_recorded_at)
            history_class = admitted.PortalHistory

            def private_archive(path):
                assert path.resolve().is_relative_to(root)
                return history_class(path, clock=lambda: private_clock)

            stack.enter_context(patch.object(replay, "shared_store", test_store))
            stack.enter_context(patch.object(replay, "now", lambda: private_clock))
            stack.enter_context(patch.object(admitted, "PortalHistory", private_archive))
        close = managed_close_once.run_once(state, run, date.fromisoformat(session), close_batches.authority()["source_id"],
                                           "2026-12-08T05:57:34.992972Z", isolated=True)
        approved = native.registry()["runs"][run]
        schedule = native.sessions(native.registry()["calendar"], include_previous=True)
        store = replay.shared_store(state / "policies.sqlite3")
        with store.transaction() as db:
            _, _, chain, _ = native.context(store, db, run, approved["policy_id"], approved, schedule)
    assert close["status"] == "completed", close
    assert chain[-2]["open_input_receipts"] == pins
    assert chain[-2]["positions"] == ({two.SECURITY: expected} if expected != "0" else {})
    if ioc:
        order, = chain[-2]["opening_orders"]
        assert order["constraints"] == [expected_reason]
        assert order["requested_quantity"] == "4" and order["filled_quantity"] == expected
        assert int(order["cancelled_quantity"]) == 4 - int(expected)
        assert execution["receipt"]["opening_orders"] == chain[-2]["opening_orders"]
        if expected == "0":
            assert chain[-2]["fills"] == [] and chain[-2]["cash"] == "1000.00"
            assert order["state"] == "cancelled"
        elif expected == "2":
            assert chain[-2]["cash"] == "799.80" and chain[-2]["fees_to_date"] == "0.20"
            assert order["state"] == "partially_filled_cancelled" and order["constraints"] == ["opening_capacity"]
    else:
        assert "opening_orders" not in chain[-2] and "open_execution_policy" not in chain[-2]
    assert chain[-1]["ledger_id"] == close["daily_report"]["ledger_snapshot_id"]
    assert chain[-1]["event_upper_seq"] == close["native_close"]["event_upper_seq"] == 3
    portal = portal_read(root, state, registry, close)
    assert portal["effective_policy"]["config_id"] == approved["policy_id"]
    assert original == {str(path): pin(path) for path in protected}
    return {"status": "PASS_BOTH_CANONICAL_PUBLISHERS_TO_03_AND_04_IN_ISOLATION", "run_id": run,
            "controlled_open_clocks": True, "approved_licensed_close_data_copy": pin(quote_path),
            "opening": opening_receipt, "target_published": signed_target, "target_intake": target_intake,
            "market_published": signed_market, "market_intake": market_intake, "03_execution": execution,
            "03_native_open_event": chain[-2], "04_original_close": close, "portal_reopened": portal,
            "original_paths_unchanged": original,
            "formal_writes": 0, "live_orders": 0, "external_calls": 0}


def verify_next_book(root, filled):
    quotes = HERE / "pipeline-ioc-partial-jxzo4kai/intake/state/data_support/quote_batches.sqlite3"
    result = verify(root, ioc=True, executable=filled, expected=filled, close_recorded_at="2026-12-08T06:01:00Z",
                    quote_path=quotes)
    checker = fixture_module("_next_book_check", "managed_ioc_orders_display_candidate/verify_candidate.py")
    files = root / "intake"
    state, registry = files / "state", files / "combined-registry.json"
    ready = result["portal_reopened"]["at_report_registration"]
    copied_books = checker.hashes(state)
    with registry_storage(state), patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)), \
            patch.object(intake, "CONTROL_DIR", HERE), patch.object(execute, "CONTROL_DIR", HERE):
        proof = checker.test_next_position_read(state, result, ready, read(registry), read(files / "02-target.json"))
    assert proof["status"] == "read_actual_book" and proof["actual_previous_quantity"] == filled
    assert copied_books == checker.hashes(state)
    return result | {"next_position_read": proof, "next_position_read_databases_unchanged": True}


def cash_reserve_after_partial_sell():
    sell, buy = "SHARADAR:1", "SHARADAR:2"
    prices = {sell: Decimal(100), buy: Decimal(20)}
    rate = Decimal(".001")
    plan = execute.engine.fills_for({sell: Decimal(-5), buy: Decimal(4)}, prices, rate)
    target = {"price_limits": {sell: {"sell_floor": "99"}, buy: {"buy_cap": "21"}}}
    quotes = {sell: {"executable_quantity": "1"}, buy: {"executable_quantity": "10"}}
    fills, orders = execute.opening_ioc(plan, prices, quotes, target, rate, Decimal(0), Decimal(500), Decimal(".1"),
                                        "private-run", "private-target", "2026-12-07T14:30:00Z")
    assert [(trade[0], trade[1]) for trade in fills] == [(sell, Decimal(-1)), (buy, Decimal(2))]
    assert [order["constraints"] for order in orders] == [["opening_capacity"], ["cash_reserve"]]
    cash = execute.engine.cash_effect(fills)
    assert cash == Decimal("59.86")
    return {"opening_orders": orders, "actual_cash": str(cash)}


def verify_portal_draft(root):
    http = build_opener(ProxyHandler({}))
    with http.open("http://127.0.0.1:8765/api/user-config?strategy=value", timeout=5) as response:
        state = json.load(response)
    draft = state["draft"]
    assert draft["status"] == "draft" and state["effective"] is None
    assert (draft["budget"], draft["currency"], draft["max_position_pct"]) == ("10000", "USD", "10")
    fields = ("budget", "currency", "risk_preference", "max_positions", "max_position_pct",
              "max_gross_exposure_pct", "max_order_qty", "max_drawdown_pct", "limit_action", "drawdown_action")
    settings = {key: draft[key] for key in fields}
    result = verify(root, opening_price="450.00", expected="2",
                    funding_settings=settings, target_weight="0.10", buy_cap="460.00")
    assert all(result["portal_reopened"]["effective_policy"][key] == value for key, value in settings.items())
    event = result["03_native_open_event"]
    assert event["cash"] == "9099.10" and event["fees_to_date"] == "0.90"
    return result | {"actual_portal_draft": {"config_id": draft["config_id"], "sha256": replay.document(draft)[1]},
                     "fixture_funding_settings": settings, "fixture_target_weight": "0.10"}


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "serve":
        from serve import main

        registry, state = (Path(arg).resolve() for arg in sys.argv[2:])
        assert state.is_relative_to(HERE) and registry.is_relative_to(state.parent)
        source = HERE.parents[1] / "execution/wave9/source_manifest.json"
        sys.argv = ["serve.py", "--port", "0", "--state-dir", str(state),
                    "--research-close-source", str(source)]
        with registry_storage(state), patch.multiple(native, REGISTRY=registry, REGISTRY_SHA=pin(registry)), \
                patch.object(intake, "CONTROL_DIR", HERE), patch.object(execute, "CONTROL_DIR", HERE):
            main()
    elif len(sys.argv) == 2 and sys.argv[1] == "portal-draft":
        root = Path(mkdtemp(prefix="pipeline-portal-draft-", dir=HERE))
        print(write(root / "RESULT.json", verify_portal_draft(root)))
    elif len(sys.argv) == 2 and sys.argv[1] == "next-book":
        for filled in ("2", "0"):
            root = Path(mkdtemp(prefix=f"pipeline-next-book-{filled}-", dir=HERE))
            print(write(root / "RESULT.json", verify_next_book(root, filled)), flush=True)
    elif len(sys.argv) == 2 and sys.argv[1] == "ioc":
        cash_case = cash_reserve_after_partial_sell()
        for tag, quantity, price, expected in (("partial", "2", "100", "2"), ("zero-capacity", "0", "100", "0"),
                                               ("price-limit", "50", "101", "0")):
            root = Path(mkdtemp(prefix=f"pipeline-ioc-{tag}-", dir=HERE))
            reason = "price_limit" if tag == "price-limit" else "opening_capacity"
            result = verify(root, ioc=True, executable=quantity, opening_price=price, expected=expected,
                            expected_reason=reason)
            result["cash_reserve_after_partial_sell"] = cash_case
            print(write(root / "RESULT.json", result), flush=True)
    else:
        root = Path(mkdtemp(prefix="pipeline-", dir=HERE))
        print(write(root / "RESULT.json", verify(root)))
