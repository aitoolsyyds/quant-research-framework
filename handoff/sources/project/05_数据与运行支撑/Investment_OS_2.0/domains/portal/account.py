"""Create the combined-account read model from closed 02/03/04 records.

The host owns the read transaction and the independent source pins. Build
a candidate without prior UI data. Verify the separately saved candidate
against those same records before registering a Portal run. The HTTP reader
checks only frozen artifacts and access, never invoking the research chain.
"""
from copy import deepcopy
from decimal import Decimal

from domains.control.contracts import _hash, _require, _time, digest
from domains.execution.admission import _pin
from .execution import execution_rows
from .workspace import Workspace

SOURCE = "portal.account"
RECORDS = "portal.records"
REVIEW = "portal.review"
SCHEMA = "combined-account/1"


def _money(cents):
    _require(type(cents) is int, "NONINTEGER_CENTS")
    amount, fraction = divmod(abs(cents), 100)
    return ("-" if cents < 0 else "") + f"{amount}.{fraction:02d}"


def _load_target(db, planning, expected, origin, pin):
    from domains.quant.service import read_net_receipt
    plan, output = read_net_receipt(db, planning, origin=origin, expected_origin=pin)
    _require(output == expected, "NET_RECEIPT_CONFLICT")
    return plan


def _sources(db, current, prior, statuses, config, trusted):
    _require(db.in_transaction and db.execute("PRAGMA query_only").fetchone()[0] == 1,
             "READ_ONLY_TRANSACTION_REQUIRED")
    portfolio = current["portfolio"]
    control = trusted["current"]
    pins = control["portfolio"]
    _require("view" not in portfolio and portfolio.keys() == pins.keys(), "ACCOUNT_SOURCE_SET")
    for key, row in portfolio.items():
        _pin(pins, key, row)
    for key in ("sources", "batches"):
        _pin(control, key, current[key])
    _pin(trusted, "config", config)
    _pin(trusted, "statuses", statuses)
    _require(prior.keys() == trusted["prior"].keys(), "PRIOR_INDEX")
    from domains.quant.service import read_prior_net_receipt
    for run, cycle in prior.items():
        read_prior_net_receipt(db, run, cycle, expected_cycle=trusted["prior"][run])
    return _load_target(db, portfolio["planning"], trusted["net"], current.get("origin"), control.get("origin"))


def _rows(portfolio, plan, prior, sources):
    inputs, report = portfolio["inputs"], portfolio["report"]
    decision = portfolio["decision"]
    first, last = inputs["audits"][0], inputs["audits"][-1]
    end = last["snapshot"]
    start, final = report["valuation"]["points"][0], report["valuation"]["points"][-1]
    chain = report["comparison"]["chain"]
    _require(first["digest"] == start["audit_digest"] and last["digest"] == final["audit_digest"]
             and end["digest"] == final["snapshot_digest"] == report["snapshot_digest"]
             and report["event_upper_seq"] == end["event_upper_seq"] == final["event_upper_seq"]
             and end["ledger_id"] == report["ledger_id"] == report["source_ledger_id"]
             and report["run_id"] == end["run_id"] == report["source_run_id"]
             and not report["valuation"]["excluded"] and not report["stale"]
             and report["execution_eligible"] is False, "ACCOUNT_CUT_CONFLICT")
    _require(chain["target"]["source_sha256"] == plan["target_id"]
             and chain["risk"]["source_sha256"] == digest(decision)
             and chain["execution"]["source_sha256"] == end["history_digest"]
             and chain["score"]["source_sha256"] == digest(portfolio["risk"]["reports"])
             and decision["decision"] == "allow" and decision["execution_eligible"] is False,
             "ACCOUNT_CHAIN_CONFLICT")
    fills = execution_rows(inputs, portfolio["risk"], decision, prior=prior, sources=sources)
    target_rows = [dict(record_id="target-" + key, instrument_id=key, target_id=plan["target_id"],
                        target_qty=str(row["target"]), available_at=chain["target"]["available_at"],
                        source_ref=chain["target"]["source_ref"], source_sha256=digest(plan),
                        valid_until=plan["expires_at"])
                   for key, row in sorted(plan["account_target"]["positions"].items())]
    risk = dict(record_id="risk", decision=decision["decision"], target_id=plan["target_id"],
                source_ref=chain["risk"]["source_ref"], available_at=decision["as_of"],
                receipt_sha256=digest(decision), source_sha256=digest(decision),
                valid_until=decision["valid_until"], label="原风控决定（仅供回看）")
    prices = {r["instrument_id"]: r for r in final["marks"]}
    _require(len(prices) == len(final["marks"]) and end["positions"].keys() <= prices.keys()
             and final["positions"] == end["positions"] and final["nav_cents"] == report["nav_cents"],
             "ACCOUNT_MARK_CONFLICT")
    funds = dict(cash=_money(end["cash_cents"]), settled_cash=_money(end["settled_cents"]),
                 frozen_cash=_money(end["frozen_cents"]), available_cash=_money(end["available_cents"]))
    holdings = [dict(record_id="holding-" + key, instrument_id=key, quantity=str(lot["qty"]),
                     source_ref=last["authority_ref"], source_sha256=digest(last), available_at=last["checked_at"],
                     event_seq=end["event_upper_seq"], event_ledger_id=end["ledger_id"],
                     cost=_money(lot["cost_cents"]), mark=_money(prices[key]["price_cents"]),
                     evidence_ids=[prices[key]["source_ref"]], **funds)
                for key, lot in sorted(end["positions"].items())]
    common = dict(source_ref=report["source_ref"], source_sha256=digest(report),
                  available_at=report["checked_at"], fees=_money(report["fees_cents"]), nav=_money(report["nav_cents"]))
    summary = dict(record_id="summary", holdings_count=len(holdings), fills_count=len(fills),
                   evidence_ids=[last["authority_ref"]], **common, **funds)
    performance = dict(record_id=report["report_id"], opening_nav=_money(start["nav_cents"]),
                       closing_nav=common["nav"], nav_cents=report["nav_cents"], fees_cents=report["fees_cents"],
                       start_at=report["start_at"], end_at=report["as_of"], status=report["status"], **common)
    return dict(overview=[summary], portfolio=target_rows, risk=[risk], execution=fills,
                holdings=holdings, performance=[performance])


def build_snapshot(db, current, prior, statuses, *, config, trusted, published_at, now, host=None,
                   context_host=None, review_host=None):
    """No writes or grants. An unreviewed candidate cannot be served as a reviewed account."""
    from .research import research_pages
    from .context import context_page
    from .evidence import evidence_pages
    from domains.acceptance import limits
    frozen = digest(trusted)
    plan = _sources(db, current, prior, statuses, config, trusted)
    portfolio = current["portfolio"]
    report = portfolio["report"]
    decision_at = _time(plan["request"]["decision_at"])
    _require(_time(config["effective_at"]) <= decision_at <= _time(portfolio["decision"]["as_of"])
             <= _time(report["as_of"]) <= _time(report["checked_at"]) <= _time(published_at) <= _time(now)
             and Decimal(config["budget"]) == Decimal(_money(plan["portal_limit_cents"])),
             "ACCOUNT_TIME_OR_BUDGET")
    pages = _rows(portfolio, plan, prior, current["sources"])
    gaps = {"performance": list(report["gaps"])}
    common, strategies, missing = limits.selected(portfolio["risk"], config, plan["request"]["decision_at"],
                                                   portfolio["inputs"]["events"])
    if missing:
        gaps["personal"] = missing
    risk = pages["risk"][0]
    risk.update(limits.display_limits(common), policy_sha256=digest(common))
    for sid, row in strategies.items():
        pages["risk"].append(dict(risk, **limits.display_limits(row["strategy_limits"]),
                                  record_id="risk-" + sid, origin_strategy_id=sid,
                                  label=f"策略 {sid} 的限额（仅供回看）", policy_sha256=digest(row)))
    if report["status"] == "partial" and not gaps["performance"]:
        gaps["performance"].append("REPORT_PARTIAL")
    if set(plan["pending_ids"]) - statuses.keys():
        gaps["execution"] = ["ORDER_DECISION_NOT_VERIFIED"]
    binding = {key: report[key] for key in ("run_id", "source_run_id", "account_id", "scope", "currency",
                                           "mode", "config_id", "ledger_id", "report_id", "event_upper_seq")}
    value = dict(binding, published_at=published_at, started_at=plan["request"]["decision_at"],
                 strategy_id="combined", source_ref=SCHEMA, account_sources_sha256=digest(trusted),
                 config=deepcopy(config), config_sha256=trusted["config"], pages=pages, gaps=gaps,
                 ledger_snapshot_sha256=report["snapshot_digest"], valuation_at_utc=report["as_of"],
                 source_ledger_sha256=portfolio["inputs"]["audits"][-1]["snapshot"]["history_digest"])
    pages.update(research_pages(db, current["sources"], binding=value, host=host, now=now,
                                expected_sha256=trusted["current"]["sources"]))
    if "contexts" in trusted:
        rows, missing = context_page(value, trusted["contexts"], context_host)
        if rows:
            pages["macro"] = rows
        if missing:
            gaps["macro"] = missing
    attached, limits_missing = evidence_pages(value, current, trusted, review_host or {})
    pages.update(attached)
    gaps.update(limits_missing)
    Workspace(value, run_id=value["run_id"], account_id=value["account_id"], now=now,
              expected_sha256=digest(value), permissions={"read"})
    _require(frozen == digest(trusted) and _sources(db, current, prior, statuses, config, trusted) == plan,
             "ACCOUNT_SOURCE_CHANGED")
    return value


def verify_snapshot(db, current, prior, statuses, *, config, trusted, snapshot, expected_sha256, host, now,
                    context_host=None, review_host=None):
    """Offline D00-12 verification only. Never call from HTTP or infer an access grant."""
    from domains.acceptance.carry import verify_history
    _require(digest(snapshot) == expected_sha256, "SNAPSHOT_MISMATCH")
    rebuilt = build_snapshot(db, current, prior, statuses, config=config, trusted=trusted,
                             published_at=snapshot["published_at"], now=now, host=host, context_host=context_host,
                             review_host=review_host)
    _require(digest(rebuilt) == expected_sha256, "ACCOUNT_DISPLAY_CONFLICT")
    source = dict(current, portfolio=dict(current["portfolio"], view=snapshot))
    control = trusted["current"]
    pinned = dict(control, portfolio=dict(control["portfolio"], view=expected_sha256))
    proof = verify_history(db, source, prior, statuses, trusted=dict(trusted, current=pinned), host=host, now=now)
    _require(proof["net_sha256"] == trusted["net"] and proof["delivery"]["view_sha256"] == expected_sha256,
             "ACCOUNT_REVIEW_CONFLICT")
    return dict(schema=SCHEMA, run_id=snapshot["run_id"], account_id=snapshot["account_id"],
                snapshot_sha256=expected_sha256, inputs_sha256=digest(trusted), checked_at=now,
                status=proof["history_status"], missing_prior=proof["missing_prior_admissions"],
                business="unverified", execution_eligible=False)


def check_review(snapshot, review, manifest, verified):
    """Bind a saved review to the control task and the exact content shown."""
    if RECORDS in manifest["inputs"] or "records_sha256" in review:
        _require(RECORDS in manifest["inputs"] and "records_sha256" in review, "HOST_RECORDS_REQUIRED")
        _hash(review["records_sha256"])
        _require(manifest["inputs"][RECORDS] == review["records_sha256"], "HOST_RECORDS_CONFLICT")
    _require(list(map(_time, manifest["sample_window"])) ==
             [_time(snapshot["started_at"]), _time(snapshot["valuation_at_utc"])], "ACCOUNT_WINDOW_CONFLICT")
    _require(snapshot["source_ref"] == review["schema"] == SCHEMA
             and manifest["inputs"][SOURCE] == snapshot["account_sources_sha256"] == review["inputs_sha256"]
             and manifest["inputs"]["ledger"] == snapshot["source_ledger_sha256"]
             and review["snapshot_sha256"] == manifest["artifacts"]["portal.snapshot"]
             and review["run_id"] == snapshot["run_id"] and review["account_id"] == snapshot["account_id"]
             and review["business"] == "unverified" and review["execution_eligible"] is False
             and _time(snapshot["published_at"]) <= _time(review["checked_at"]) <= _time(verified)
             <= _time(manifest["as_of"]), "ACCOUNT_REVIEW_MISMATCH")
    missing = review["missing_prior"]
    _require(type(missing) is list and review["status"] == ("partial" if missing else "matched_records")
             and (not missing or "ORDER_DECISION_NOT_VERIFIED" in snapshot["gaps"]["execution"]),
             "ACCOUNT_REVIEW_STATUS")
