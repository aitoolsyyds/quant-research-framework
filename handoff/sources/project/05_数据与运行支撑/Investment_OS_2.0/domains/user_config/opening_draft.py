"""Store the proposed cash allocation for a first local stock simulation."""
from decimal import Decimal
import re

from .store import ACCOUNT, check, document, instant


KIND = "03_managed_opening_draft"
SCOPES = ("value", "short_term", "combined")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}")
CASH = re.compile(r"[0-9]{1,14}(?:\.[0-9]{1,2})?")
BASIS_POINTS = re.compile(r"[0-9]{1,3}")


def latest(store, db, scope, as_of=None):
    owner = document([ACCOUNT, scope])[1]
    rows = store.read_owner(db, KIND, owner)
    if as_of is not None:
        cutoff = instant(as_of)
        rows = (row for row in rows if instant(row["saved_at"]) <= cutoff)
    return owner, max(rows, key=lambda row: instant(row["saved_at"]), default=None)


def read(store, scope):
    with store.transaction() as db:
        return latest(store, db, scope)[1]


def binding_status(store, db, scope, at, versions, policy):
    _, draft = latest(store, db, scope, as_of=at)
    if draft is None:
        return "missing"
    saved_at = draft["saved_at"]
    content = {key: value for key, value in draft.items() if key != "draft_id"}
    if (draft["draft_id"] != document(content)[1] or draft["status"] != "pending_run_approval"
            or draft["policy_scope"] != scope):
        return "unavailable"
    expected = (policy["config_id"], document(policy)[1])
    if (draft["policy_id"], draft["policy_sha256"]) != expected:
        return "policy_changed"
    if store.state_for(versions, scope, saved_at)["effective"] != policy:
        return "policy_changed"
    cash = draft["initial_cash"]
    fee = draft["fee_bps"]
    if (not CASH.fullmatch(cash) or not Decimal(0) < Decimal(cash) <= Decimal(policy["budget"])
            or type(fee) is not int or not 0 <= fee <= 100 or not IDENTIFIER.fullmatch(draft["strategy_id"])):
        return "unavailable"
    return "pending_run_approval"


def save(store, scope, policy_revision, draft_revision, *, opening_strategy_id, initial_cash, fee_bps, new_window=False):
    check(scope in SCOPES, "OPENING_DRAFT_STOCK_SCOPE_REQUIRED", 400)
    check(isinstance(opening_strategy_id, str) and IDENTIFIER.fullmatch(opening_strategy_id), "OPENING_DRAFT_STRATEGY_ID_INVALID")
    check(isinstance(initial_cash, str) and CASH.fullmatch(initial_cash), "OPENING_DRAFT_CASH_INVALID")
    cash = Decimal(initial_cash)
    check(cash > 0, "OPENING_DRAFT_CASH_INVALID")
    check(isinstance(fee_bps, str) and BASIS_POINTS.fullmatch(fee_bps) and int(fee_bps) <= 100, "OPENING_DRAFT_FEE_INVALID")
    with store.transaction(write=True) as db:
        at = store.now()
        policy_state = store.state_for(store.scope_records(db, scope), scope, at)
        policy = policy_state["effective"]
        check(policy_state["revision"] == policy_revision, "OPENING_DRAFT_POLICY_CHANGED", 409)
        check(policy and policy["currency"] == "USD", "OPENING_DRAFT_EFFECTIVE_USD_REQUIRED", 409)
        check(cash <= Decimal(policy["budget"]), "OPENING_DRAFT_CASH_EXCEEDS_BUDGET")
        proposed = {"policy_scope": scope, "strategy_id": opening_strategy_id, "policy_id": policy["config_id"],
                    "policy_sha256": document(policy)[1], "initial_cash": f"{cash:.2f}", "fee_bps": int(fee_bps)}
        owner, previous = latest(store, db, scope)
        check(not new_window or (previous and draft_revision), "OPENING_DRAFT_NEW_WINDOW_REQUIRES_DRAFT", 409)
        if previous and all(previous[field] == value for field, value in proposed.items()):
            if not new_window or (previous.get("new_window") and previous["previous_revision"] == draft_revision):
                return previous
        head = previous["draft_id"] if previous else ""
        check(head == draft_revision, "OPENING_DRAFT_CHANGED", 409)
        check(not previous or instant(previous["saved_at"]) < instant(at), "CLOCK_NOT_ADVANCED", 409)
        value = {**proposed, "saved_at": at, "previous_revision": head or None, "status": "pending_run_approval"}
        if new_window:
            value["new_window"] = True
        draft_id = document(value)[1]
        return store.put(db, KIND, draft_id, owner, {**value, "draft_id": draft_id})
