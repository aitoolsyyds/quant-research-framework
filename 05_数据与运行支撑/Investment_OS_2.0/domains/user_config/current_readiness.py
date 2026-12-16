"""Read the current opening prerequisites from the native Portal stores."""

from zoneinfo import ZoneInfo

from ..historical_performance.close_observation import next_opening_window
from . import first_decision, managed_close, managed_open_sources, managed_opening, replay
from .store import instant


def planning_window(origin, observed):
    calendar = managed_close.sessions(origin, include_previous=True)
    window = next_opening_window(origin, calendar, instant(observed))
    if window is None:
        return None
    opens = instant(window["first_open_at"])
    return {**window, "status": "calendar_preview_only",
            "first_open_at_new_york": opens.astimezone(ZoneInfo("America/New_York")).isoformat(),
            "first_open_at_melbourne": opens.astimezone(ZoneInfo("Australia/Melbourne")).isoformat()}


def run_status(store, db, run, entry, calendar, observed):
    window = entry.get("opening_execution_window")
    purpose = entry.get("approval_release", {}).get("purpose")
    status = {"run_id": run, "policy_id": entry["policy_id"], "session": window["session_date"] if window else None,
              "open_at_utc": window["open_at"] if window else None, "approval_purpose": purpose,
              "open_source": "not_verified",
              "market_receipt": "not_verified"}
    if purpose == "cash_opening_only" and window is None:
        return {**status, "open_source": "not_applicable", "market_receipt": "not_applicable"}
    if purpose != "opening_execution" or window is None:
        return status
    try:
        authority = managed_open_sources.publisher_authority(calendar, entry, run)
        _, _, _, authorization = authority
        now, opening = instant(observed), instant(window["open_at"])
        licensed_until = instant(authorization["valid_until"])
        if not instant(authorization["valid_from"]) <= opening < licensed_until:
            return status
        status["open_source"] = "authorized_for_window"
        target = managed_open_sources.get(store, db, run, window["session_date"], managed_open_sources.TARGET)
        if target is None or now < instant(target["registered_at"]):
            status["market_receipt"] = "awaiting_preopen_target" if now < opening else "preopen_target_missing"
            return status
        try:
            pair = managed_open_sources.bound_pair(store, db, run, window["session_date"],
                                                   target["target_id"], observed, authority)
        except ValueError as error:
            if getattr(error, "code", str(error)) != "OPEN_INPUT_MARKET_NOT_VISIBLE":
                raise
            status["target_receipt_id"] = target["receipt_id"]
            expiry = min(instant(target["signed"]["payload"]["expires_at"]), licensed_until)
            if now < opening:
                status["market_receipt"] = "awaiting_open"
            elif now >= expiry:
                status["market_receipt"] = "market_input_deadline_passed"
            else:
                status["market_receipt"] = "awaiting_registered_input"
            return status
        status.update(market_receipt="verified", market_received_at=pair["market_received_at"],
                      market_receipt_id=pair["market_receipt_id"], target_receipt_id=pair["target_receipt_id"])
    except (ValueError, OSError, KeyError, TypeError):
        return status
    return status


def snapshot(store, state, scope):
    base = {"mode": "current_paper_readiness", "strategy": scope}
    if state != managed_opening.LOCAL_STATE:
        return {**base, "status": "unavailable"}
    before, registry = managed_close.registry_binding()
    with store.transaction() as db:
        replay.verify_namespace(store, db)
        observed = store.now()
        decision = first_decision.inspect_at(store, db, scope, observed)
        policies = store.state_for(store.scope_records(db, scope), scope, observed)
        policy = policies["effective"]
        funding = None
        if policy and policy["currency"] == "USD":
            funding = {key: policy[key] for key in ("config_id", "account_id", "currency", "budget", "max_position_pct")}
        binding = decision["binding"]
        if binding and (not funding or binding["policy_id"] != funding["config_id"]):
            return {**base, "status": "unavailable"}
        runs = [run_status(store, db, run, entry, registry["calendar"], observed)
                for run, entry in sorted(registry["runs"].items())
                if entry["source_scope"] == managed_close.CURRENT and entry["policy_scope"] == scope]
    draft_status = decision["status"]
    preview = (planning_window(registry["calendar"], observed)
               if not runs and decision["schedule"] is None else None)
    after, current = managed_close.registry_binding()
    if before != after or registry["calendar"] != current["calendar"]:
        return {**base, "status": "unavailable"}
    cash_approvals = sum(run["approval_purpose"] == "cash_opening_only" for run in runs)
    execution_approvals = sum(run["approval_purpose"] == "opening_execution" and run["session"] is not None for run in runs)
    return {**base, "status": "registered_runs" if runs else "no_approved_run", "checked_at": observed,
            "funding": funding, "first_decision_status": draft_status,
            "first_decision_at_utc": decision["schedule"]["first_decision_at"] if decision["schedule"] else None,
            "registry_sha256": before["sha256"], "approved_run_count": len(runs), "runs": runs,
            "cash_only_approval_count": cash_approvals, "opening_execution_approval_count": execution_approvals,
            "planning_window": preview}
