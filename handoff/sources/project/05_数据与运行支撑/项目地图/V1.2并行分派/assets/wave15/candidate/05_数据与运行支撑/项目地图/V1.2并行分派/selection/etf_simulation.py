"""Receive a sealed test-only ETF batch using the existing 02 score and target functions."""
import csv
from decimal import Decimal
from io import StringIO
import json

from selection import (PROJECT, SCORE_COLUMNS, SECURITY_ID, body_sha, build_target, checked_bytes,
                       instant, receive_scores, require)


SCOPE = "synthetic_etf_simulation_control_only"
ROOT = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派/assets/wave15"
REGISTRY = ROOT / "fixtures/registry.json"
REGISTRY_SHA = "355c1ec3694a0912a80dba156177e9a784396f44bb7b89da0157fcc425caf775"


def eligible(member, clock):
    require(member["asset_class"] == "ETF", "ETF_ONLY_MEMBERS_REQUIRED")
    require(SECURITY_ID.fullmatch(member["security_id"]) and member["currency"] == "USD"
            and member["listing_mic"] == "ARCX" and member["unit"] == "one_fund_share",
            "ETF_SECURITY_CONTRACT_INVALID")
    require(instant(member["valid_from"]) <= clock < instant(member["valid_until"]), "ETF_MEMBER_NOT_ELIGIBLE")
    require(instant(member["qualification_received_at"]) <= clock, "ETF_QUALIFICATION_NOT_RECEIVED_AT_DECISION")
    return member["security_id"]


def available_quote(quote, security, policy, decision, execution=None):
    require(quote["security_id"] == security and quote["currency"] == "USD"
            and quote["unit"] == "one_fund_share" and quote["route"] == policy["route"], "ETF_QUOTE_IDENTITY_OR_ROUTE")
    require(quote["received_at"] is not None, "ETF_QUOTE_RECEIPT_MISSING")
    observed, receipt, expiry = (instant(quote[field]) for field in ("observed_at", "received_at", "valid_until"))
    require(observed <= receipt <= decision, "ETF_QUOTE_NOT_RECEIVED_AT_DECISION")
    require((quote["withdrawn_at"] is None) == (quote["withdrawal_received_at"] is None),
            "ETF_WITHDRAWAL_CLOCK_INVALID")
    cancelled = instant(quote["withdrawn_at"]) if quote["withdrawn_at"] is not None else None
    if cancelled is not None:
        withdrawal_receipt = instant(quote["withdrawal_received_at"])
        require(observed <= cancelled <= withdrawal_receipt, "ETF_WITHDRAWAL_CLOCK_INVALID")
        if execution is not None or withdrawal_receipt <= decision:
            require(cancelled > (execution or decision), "ETF_QUOTE_WITHDRAWN")
    require((execution or decision) < expiry, "ETF_QUOTE_NOT_VALID_AT_EXECUTION")
    bid, ask = Decimal(quote["bid"]), Decimal(quote["ask"])
    require(bid.is_finite() and ask.is_finite() and 0 < bid <= ask
            and all(type(quote[key]) is int and quote[key] > 0 for key in ("bid_shares", "ask_shares")),
            "ETF_INVALID_QUOTE_OR_QUANTITY")


def receive(case):
    registry = json.loads(checked_bytes({"path": REGISTRY, "sha256": REGISTRY_SHA}))
    require(registry["scope"] == SCOPE, "ETF_ISOLATED_TEST_GRANT_REQUIRED")
    frozen = registry["fixtures"].get(case)
    require(frozen is not None, "ETF_ISOLATED_CASE_NOT_APPROVED")
    plan = json.loads(checked_bytes({"path": REGISTRY.parent / frozen["name"], "sha256": frozen["input_sha256"]}))
    policy = plan["policy"]
    require(plan["scope"] == policy["scope"] == SCOPE
            and plan["authority_id"] == registry["authority_id"]
            and frozen["policy_sha256"] == body_sha(policy)
            and policy["user_business_approval"] is None and policy["order_authorization"] is False,
            "ETF_ISOLATED_POLICY_GRANT_MISSING")
    require(policy["strategy_id"] == plan["strategy_id"] and policy["account_id"] == plan["account"]
            and policy["currency"] == "USD" and policy["max_positions"] == 1, "ETF_POLICY_STRATEGY_MISMATCH")
    cuts = [instant(value) for value in plan["cuts"]]
    decisions = [instant(value) for value in plan["decisions"]]
    expiries = [instant(value) for value in plan["target_expiries"]]
    require(len(cuts) == 4 and len(decisions) == len(expiries) == 3 and instant(plan["cutoff"]) == decisions[0]
            and all(a < b for a, b in zip(cuts, cuts[1:]))
            and all(d < cut < expiry <= checkpoint for d, cut, expiry, checkpoint in
                    zip(decisions, cuts[:3], expiries, cuts[1:], strict=True))
            and cuts[0] < decisions[1] and cuts[1] < decisions[2]
            and cuts[-1] <= instant(plan["report_inputs_ready_at"]), "ETF_DECISION_OR_EXECUTION_WINDOW_INVALID")
    require(instant(policy["valid_from"]) <= decisions[0] < cuts[-1] < instant(policy["valid_until"]),
            "ETF_ISOLATED_POLICY_NOT_EFFECTIVE")
    require(instant(policy["received_at"]) <= decisions[0], "ETF_POLICY_NOT_RECEIVED_AT_DECISION")
    ids = {eligible(member, decisions[0]) for member in plan["members"]}
    require(len(ids) == len(plan["members"]) > 0, "ETF_DUPLICATE_OR_MISSING_MEMBER")
    stamps = []
    for rating in plan["scores"]:
        observed, received, published = (instant(rating[field]) for field in
                                         ("observed_at", "input_received_at", "rating_received_at"))
        require(observed <= received <= published <= decisions[0], "ETF_RATING_NOT_RECEIVED_AT_DECISION")
        stamps.append(published)
    require(bool(stamps), "ETF_BATCH_EMPTY")
    signal = max(stamps).isoformat()
    entry = {"batch_id": plan["batch_id"], "period_id": plan["period"], "factor_id": plan["factor"],
             "definition_version": plan["version"], "rows": len(stamps), "status": "COMPLETE_NONEMPTY"}
    metadata = {**entry, "signal_available_at": signal, "complete_batch": True, "batch_status": entry["status"],
                "eligible_denominator": len(ids), "eligible_without_valid_score": 0}
    stream = StringIO()
    writer = csv.DictWriter(stream, SCORE_COLUMNS)
    writer.writeheader()
    for rating in plan["scores"]:
        writer.writerow({**{field: metadata[field] for field in SCORE_COLUMNS
                            if field not in ("security_id", "score")},
                         "security_id": rating["security_id"], "score": rating["score"]})
    scores = receive_scores(entry, metadata, stream.getvalue().encode(), ids, decisions[0], historical_percentile=False)
    bindings = {"test_scope": SCOPE, "registry_sha256": REGISTRY_SHA, "fixture_sha256": frozen["input_sha256"],
                "independent_policy_sha256": frozen["policy_sha256"]}
    opening = build_target(metadata, scores, (cuts[0].date().isoformat(), cuts[0], expiries[0]),
                           {"top_k": 1, "currency": "USD", "policy_id": policy["policy_id"]}, bindings)["target"]
    selected, = opening["positions"]
    security = selected["security_id"]
    selected_member, = [member for member in plan["members"] if member["security_id"] == security]
    eligible(selected_member, decisions[1])
    require(cuts[1] < instant(selected_member["valid_until"]), "ETF_MEMBER_NOT_ELIGIBLE")
    require([quote["id"] for quote in plan["quotes"]] == ["open", "exit"], "ETF_REQUIRED_QUOTE_SET_MISMATCH")
    for quote, clock in zip(plan["quotes"], decisions[:2], strict=True):
        available_quote(quote, security, policy, clock)
    targets = []
    for index, (decision, cut, expiry) in enumerate(zip(decisions, cuts[:3], expiries, strict=True)):
        target = {**opening, "strategy_id": policy["strategy_id"], "session_date": cut.date().isoformat(),
                  "decision_at": decision.isoformat(), "earliest_execution_at": cut.isoformat(),
                  "expires_at": expiry.isoformat(), "positions": [selected] if index == 0 else [],
                  "cash_weight": "0" if index == 0 else "1"}
        targets.append({"status": "TARGET", "target": target, "target_id": body_sha(target)})
    return plan, {"scope": SCOPE, "case": case, "status": "ETF_SYNTHETIC_02_ACCEPTED", "bindings": bindings,
                  "eligible_count": len(ids), "accepted_ratings_count": len(scores),
                  "selected_security": security, "rating_available_at": signal,
                  "targets": targets, "actual_order_authority": False}
