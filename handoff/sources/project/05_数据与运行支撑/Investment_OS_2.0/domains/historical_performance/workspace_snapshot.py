"""Read-only workbench projections for sealed history and approved paper runs."""

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import re
import sqlite3
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

from . import data


API = "/api/workspace-snapshot"
WINDOW = "mara-mvp-2021-06-demo"
STRATEGY = "mara-mvp"
SOURCE_BINDING = ("mode", "account_id", "source_run_id", "ledger_id", "ledger_snapshot_sha256",
                  "report_id", "event_upper_seq", "config_id", "valuation_at_utc")


def historical_snapshot(entry, run, config, report, ledger, feedback):
    end = ledger["events"][-1]
    execution_config = ledger["config"]
    data.require(
        report["source_ledger_id"] == end["ledger_id"]
        and report["source_ledger_sha256"] == data.document(ledger)[1]
        and report["event_upper_seq"] == end["event_upper_seq"]
        and data.instant(report["valuation_as_of"]) == data.instant(end["as_of"])
        and Decimal(report["closing_nav"]) == Decimal(end["nav_exact"])
        and Decimal(report["fees"]) == Decimal(end["fees_to_date"])
        and ledger["run_id"] == run["source_run_id"]
        and config["account_id"] == run["account_id"] == report["account_id"] == execution_config["account_id"]
        and config["strategy_id"] == run["strategy_id"] == execution_config["strategy_id"]
        and config["currency"] == report["currency"] == execution_config["currency"]
        and report["execution_assumptions"]["actual_broker_orders"] is False,
        "WORKSPACE_SOURCE_MISMATCH",
    )
    valued_at = data.instant(report["valuation_as_of"])
    return {
        "schema": "portal.workspace.v1",
        "status": "available",
        "mode": "historical_replay",
        "scope": report["scope"],
        "source": {"key": entry.key, "ledger_origin": ledger["source"], "publication_db_sha256": entry.digest},
        "account_id": run["account_id"],
        "strategy_id": run["strategy_id"],
        "run_id": run["run_id"],
        "source_run_id": run["source_run_id"],
        "ledger_id": report["source_ledger_id"],
        "ledger_snapshot_sha256": report["ledger_snapshot_sha256"],
        "source_ledger_sha256": report["source_ledger_sha256"],
        "event_upper_seq": report["event_upper_seq"],
        "report_id": report["report_id"],
        "config_id": config["config_id"],
        "config_sha256": run["config_sha256"],
        "valuation_at_utc": valued_at.isoformat(),
        "valuation_at_new_york": valued_at.astimezone(ZoneInfo("America/New_York")).isoformat(),
        "valuation_at_melbourne": valued_at.astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
        "published_at": feedback["available_at"],
        "currency": report["currency"],
        "portfolio": {
            "cash": end["cash"],
            "nav": report["closing_nav"],
            "holdings": [
                {"security_id": key, "quantity": quantity, "mark": end["marks"].get(key)}
                for key, quantity in sorted(end["positions"].items()) if Decimal(quantity) != 0
            ],
        },
        "risk": {
            "limits": execution_config["mvp_risk_limits"],
            "policy_version": execution_config.get("policy_version"),
            "execution_config_sha256": data.document(execution_config)[1],
            "decisions": None,
            "peak_position_pct": report["execution_assumptions"].get("peak_observed_position_pct"),
        },
        "execution": {
            "matching": report["execution_assumptions"]["matching"],
            "order_states": None,
            "fills": [
                {**{key: fill[key] for key in ("security_id", "side", "quantity", "notional", "fee")},
                 "event_at": event["as_of"], "event_seq": event["event_upper_seq"],
                 "event_ledger_id": event["ledger_id"]}
                for event in ledger["events"] for fill in event.get("fills", ())
            ],
        },
        "performance": {
            **{key: report[key] for key in ("opening_nav", "closing_nav", "fees", "net_return_pct", "max_drawdown_pct")},
            "return_basis": report["return_basis"],
            "valuations": [
                {key: row[key] for key in ("at", "nav", "period_net_return_pct")} for row in report["valuations"]
            ],
        },
    }


def select_historical_workspace(decision_at=None):
    entry = data.window_entries(WINDOW, data.windows())[STRATEGY]
    return data.single_view(entry, decision_at, include_workspace=True)


def paper_snapshot(day, detail, policy):
    portfolio, report = detail["closing_portfolio"], detail["original_report"]
    close = detail["managed_close"]
    data.require(portfolio["policy_id"] == policy["config_id"]
                 and portfolio["policy_sha256"] == data.document(policy)[1], "WORKSPACE_PAPER_POLICY_MISMATCH")
    valued_at = data.instant(portfolio["valuation_as_of"])
    fills = []
    orders = []
    for event in detail.get("opening_execution", ()):
        fills.extend({**fill, "event_seq": event["event_upper_seq"], "event_at": event["as_of"],
                      "event_ledger_id": event["ledger_snapshot_id"]} for fill in event.get("fills", ()))
        orders.extend(event.get("opening_orders", ()))
    return {
        "schema": "portal.workspace.v1", "status": "available",
        "mode": "current_paper" if portfolio["scope"] == "managed_current_close" else "isolated_control",
        "scope": portfolio["scope"], "label": f"{day} · {portfolio['strategy_id']}",
        "source": {"key": close["source_id"], "ledger_origin": "03_managed_daily_close",
                   "report_revision": close["revision"], "receipt_id": close["receipt_id"]},
        "run_id": portfolio["run_id"], "source_run_id": portfolio["run_id"],
        "account_id": portfolio["account_id"], "strategy_id": portfolio["strategy_id"],
        "ledger_id": portfolio["ledger_snapshot_id"], "ledger_snapshot_sha256": portfolio["ledger_snapshot_sha256"],
        "source_ledger_sha256": report["source_ledger_sha256"], "event_upper_seq": portfolio["event_upper_seq"],
        "report_id": portfolio["report_id"], "config_id": portfolio["policy_id"], "config_sha256": portfolio["policy_sha256"],
        "valuation_at_utc": valued_at.isoformat(),
        "valuation_at_new_york": valued_at.astimezone(ZoneInfo("America/New_York")).isoformat(),
        "valuation_at_melbourne": valued_at.astimezone(ZoneInfo("Australia/Melbourne")).isoformat(),
        "published_at": close["registered_at"], "currency": portfolio["currency"],
        "portfolio": {"cash": portfolio["cash"], "nav": portfolio["nav"],
                      "holdings": [{"security_id": row["instrument_id"], "quantity": row["quantity"], "mark": row["mark"]}
                                   for row in portfolio["positions"]]},
        "risk": {"limits": {key: policy[key] for key in ("max_position_pct", "max_positions", "max_order_qty",
                                                        "max_gross_exposure_pct", "max_drawdown_pct")},
                 "policy_version": portfolio["policy_id"], "decisions": detail.get("opening_rejection")},
        "execution": {"order_states": orders or None, "fills": fills},
        "performance": {key: report[key] for key in ("opening_nav", "closing_nav", "fees", "net_return_pct",
                                                    "max_drawdown_pct", "return_basis", "valuations")},
    }


def paper_choices(state, registry, reported):
    from . import admitted, managed_close as reports
    from domains.user_config import managed_close as native

    approved = {run: entry for run, entry in registry["runs"].items() if entry["source_scope"] == native.CURRENT}
    if not approved:
        return {"mode": "current_paper", "status": "no_approved_run", "choices": []}
    archive = admitted.PortalHistory(admitted.history_path(state))
    choices = {}
    if archive.path.is_file():
        with archive.transaction() as db:
            for run, approval in approved.items():
                records = db.execute("SELECT owner,id FROM portal_records WHERE kind=? AND substr(owner,1,?)=?",
                                     (reports.KIND, len(run) + 1, run + "/")).fetchall()
                for owner, record_id in records:
                    row = archive.read_record(db, reports.KIND, record_id)
                    if data.instant(row["registered_at"]) > data.instant(reported):
                        continue
                    if row["scope"] != native.CURRENT or not row.get("batch_valuation"):
                        continue
                    day, report = row["session_date"], row["report"]
                    data.require(row["source_run_id"] == run and owner == reports.key(run, day)
                                 and row["policy_id"] == approval["policy_id"]
                                 and row["policy_sha256"] == approval["policy_sha256"]
                                 and approval["opening_baseline"]["session_date"] < day
                                 and report["source_ledger_id"] == row["ledger_snapshot_id"]
                                 and report["event_upper_seq"] == row["event_upper_seq"],
                                 "WORKSPACE_PAPER_CHOICE_SOURCE_MISMATCH")
                    previous = choices.get((day, run))
                    if previous is None or row["revision"] > previous["revision"]:
                        choices[(day, run)] = {
                            "date": day, "run_id": run, "strategy": row["strategy"], "decision_at": reported,
                            "ledger_id": row["ledger_snapshot_id"], "report_id": report["report_id"],
                            "revision": row["revision"],
                        }
    return {"mode": "current_paper", "status": "runs_available" if choices else "approved_awaiting_first_close",
            "choices": [choices[key] for key in sorted(choices, reverse=True)]}


def current_paper(handler, query):
    from .close_reports import ReadError, managed_day
    from domains.user_config import managed_close as native

    if set(query) == {"mode"}:
        before, registry = native.registry_binding()
        choices = paper_choices(handler.state_dir, registry, data.timestamp(datetime.now(timezone.utc).isoformat()))
        if native.registry_binding()[0] != before:
            raise ReadError("WORKSPACE_REVISION_MISMATCH", 409)
        return handler.send_json(200, choices)

    required = {"mode", "run", "date", "decision_at"}
    if not required <= set(query) or set(query) - required - {"ledger_id", "report_id"}:
        raise ReadError("INVALID_QUERY", 400)
    run, day_text, reported = (query[key] for key in ("run", "date", "decision_at"))
    day = date.fromisoformat(day_text)
    if (not re.fullmatch(r"[0-9a-f]{64}", run) or day.isoformat() != day_text
            or data.instant(reported) > datetime.now(timezone.utc)):
        raise ReadError("INVALID_QUERY", 400)
    before, registry = native.registry_binding()
    approved = registry["runs"].get(run)
    if not approved or approved["source_scope"] != native.CURRENT:
        raise ReadError("WORKSPACE_PAPER_RUN_NOT_APPROVED", 404)
    calendar = native.sessions(registry["calendar"], include_previous=True)
    store = native.replay.shared_store(handler.state_dir / "policies.sqlite3")
    with store.transaction() as db:
        config, policy, _, _ = native.context(store, db, run, approved["policy_id"], approved, calendar)
    detail = managed_day(handler.state_dir, run, config["strategy_id"], day, reported, include_fills=True)
    if detail["status"] != "ready" or "closing_portfolio" not in detail:
        raise ReadError("WORKSPACE_PAPER_REPORT_NOT_AVAILABLE", 404)
    snapshot = paper_snapshot(day_text, detail, policy)
    if (snapshot["mode"] != "current_paper" or native.registry_binding()[0] != before
            or any(query.get(key, snapshot[key]) != snapshot[key] for key in ("ledger_id", "report_id"))):
        raise ReadError("WORKSPACE_REVISION_MISMATCH", 409)
    snapshot["selection"] = {"run": run, "date": day_text, "decision_at": reported,
                             **{key: snapshot[key] for key in ("ledger_id", "report_id")}}
    snapshot["detail_path"] = "/apps/web/research-history#close-reports?" + urlencode({
        "period": "day", "date": day_text, "reported_at": reported, "managed_run": run,
        "managed_strategy": config["strategy_id"], "expected_ledger_id": snapshot["ledger_id"],
        "expected_report_id": snapshot["report_id"]})
    return handler.send_json(200, snapshot)


def get(handler, url):
    from .close_reports import ReadError
    from domains.user_config.routes import parse_query

    if handler.headers.get_all("Host") != [f"127.0.0.1:{handler.server.server_port}"]:
        return handler.send_json(400, {"error": "INVALID_HOST"})
    try:
        query = parse_query(url.query, {"decision_at", "ledger_id", "report_id", "mode", "run", "date"})
        if query.get("mode") == "current_paper":
            return current_paper(handler, query)
        if query.keys() & {"mode", "run", "date"}:
            raise ValueError
        if "decision_at" in query:
            data.instant(query["decision_at"])
    except ReadError as error:
        return handler.send_json(error.status, {"error": error.code})
    except (ValueError, OverflowError):
        return handler.send_json(400, {"error": "INVALID_QUERY"})
    except (OSError, KeyError, sqlite3.Error, TypeError):
        return handler.send_json(503, {"error": "WORKSPACE_SOURCE_UNAVAILABLE"})
    try:
        selected = select_historical_workspace(query.get("decision_at"))
    except (OSError, KeyError, sqlite3.Error):
        return handler.send_json(503, {"error": "WORKSPACE_SOURCE_UNAVAILABLE"})
    except (ValueError, InvalidOperation, TypeError, IndexError):
        return handler.send_json(409, {"error": "WORKSPACE_SOURCE_MISMATCH"})
    workspace = selected.get("workspace")
    if workspace is None:
        return handler.send_json(404, {"status": "not_yet_available", "mode": "historical_replay"})
    if any(query.get(key, workspace[key]) != workspace[key] for key in ("ledger_id", "report_id")):
        return handler.send_json(409, {"error": "WORKSPACE_REVISION_MISMATCH"})
    workspace["label"] = selected["label"]
    workspace["detail_path"] = "/apps/web/research-history?" + urlencode({
        "window": WINDOW, "strategy": STRATEGY, "decision_at": selected["decision_at"],
        "ledger_id": workspace["ledger_id"], "report_id": workspace["report_id"],
    })
    return handler.send_json(200, workspace)
