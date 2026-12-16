"""Read-only 01/05 -> 02 -> 03 adapters. Caller owns provenance and policy checks.

Only build targets for review. Do not launch a job, issue orders or write the
account. All digests supplied to this API must come from independent snapshots.
"""
import json
import sqlite3
from datetime import timedelta
from decimal import Decimal, InvalidOperation, localcontext

from domains.control import batch_registry, contracts
from domains.control.contracts import digest, _require, _text, _time
from domains.data_support import snapshots, point_in_time
from domains.data_support.releases import delivery_terms, _unique
from domains.investment import service as investment
from . import allocation, factors, netting, ranking, strategy_budget, targets


def research_snapshot(db, *, portfolio_id, references, as_of, read_at, source_ref, resolve, review_terms):
    """Bind each candidate to its paired 01 transfer, then re-read evidence and revocations."""
    _require(_time(as_of) <= _time(read_at) and type(references) is dict, "INCOMPLETE_RESEARCH_INDEX")
    cards = []
    for identifier, receipt_id in sorted(references.items()):
        receipt = contracts._read(contracts._lookup(db, "receive", receipt_id))
        dispatch = contracts._read(contracts._lookup(db, "send", receipt["transfer_id"]))
        sent = dispatch["packet"]
        _require(dispatch["status"] == "sent" and receipt["status"] == "received" and receipt["receiver"] == "02"
                 and receipt["receipt_id"] == receipt_id and receipt["observed_sha256"] == digest(sent)
                 and receipt["digest"] == receipt["expected_digest"] == sent["digest"]
                 == digest({k: v for k, v in sent.items() if k != "digest"})
                 and all(receipt[k] == sent[k] for k in ("transfer_id", "run_id", "source_ref", "object_type",
                                                          "sender", "receiver", "schema_version", "as_of"))
                 and sent["object_type"] == "ResearchCard" and sent["sender"] == "01"
                 and sent["source_ref"] == identifier and _time(sent["as_of"]) <= _time(as_of),
                 "UNPAIRED_RESEARCH")
        _require(_time(sent["as_of"]) <= _time(dispatch["recorded_at"])
                 <= _time(receipt["recorded_at"]) <= _time(as_of), "RESEARCH_NOT_RECEIVED_AT_CUTOFF")
        data = sent["data"]
        current = investment.eligible(db, portfolio_id, identifier, at=as_of, read_at=read_at,
                                      resolve=resolve, review_terms=review_terms)
        _require(current["eligible"] and current["sha256"] == data["card_digest"]
                 and current["version"] == data["judgment_version"], "RECHECK_RESEARCH")
        # Ranking joins scores independently; a scored card is a separate downstream artifact.
        _require("score_ref" not in data, "EXPECTED_UNSCORED_RESEARCH_CARD")
        _require(all(current["card"][k] == v for k,v in data.items()
                     if k not in ("first_visible_at", "judgment_version", "card_digest"))
                 and current["visible_at"] == data["first_visible_at"], "CARD_CONTENT")
        cards.append(data)
    return dict(as_of=as_of, source_ref=_text(source_ref), complete=True, cards=cards)


def _dollars(cents):
    _require(type(cents) is int and cents >= 0, "BAD_CENTS")
    return f"{cents // 100}.{cents % 100:02d}"


def _request(ranked, report, book, policy):
    output, plan = report["target"], ranked["plan"]
    nav = book["nav_cents"]
    _require(nav == output["nav_cents"] and not report["issues"], "ALLOCATION_CONFLICT")
    eligible = {item["instrument_id"]:item for item in ranked["ranked"]}
    legs, remaining, actual = [], nav, {}
    for row in output["positions"]:
        sid = row["instrument_id"]
        _require(sid not in actual and row["actual"] == book["holdings"].get(sid,0), "POSITION_MISMATCH")
        item = eligible.get(sid,{})
        if row["target_qty"] > row["actual"]:
            _require(bool(item), "UNRANKED_INCREASE")
        card = item.get("judgment",{})
        action = row["action"]
        cents = row["target_cents"]
        if row["reason"] == "below_one_share" and not row["actual"] and not row["target_qty"]:
            if not row["rounding_cents"]:
                continue
            action = "set_target"
        elif not row["actual"] and not row["target_qty"]:
            continue
        if action == "set_target":
            cents += row["rounding_cents"]
        _require(0 <= cents <= remaining, "ALLOCATION_BUDGET_CONFLICT")
        remaining -= cents
        actual[sid] = row["target_qty"]
        scores = (digest([plan["factors"], sid, item["contributions"]])
                  if item and plan["route"] != "research" else None)
        legs.append(dict(instrument_id=sid, price=_dollars(row["price_cents"]), reason=row["reason"],
                         weight=f"{cents}/{nav}", action=action, buy_price_cap=card.get("buy_price_cap"),
                         judgment_ref=card.get("card_digest"), score_ref=scores))
    window = ranked["window"]
    request = {k:plan[k] for k in ("account_id","mode","strategy_id","config_id","currency","route")}
    request.update(decision_id=plan["run_id"], constraint_ref=digest([policy, report["input_sha256"]]),
                   data_snapshot=plan["market_sha256"], universe_sha256=ranked["universe_sha256"],
                   decision_at=plan["as_of"], earliest_execution_at=window["earliest_execution_at"],
                   valid_until=min((window["valid_until"], policy["valid_until"]), key=_time),
                   holdings=book["holdings"], position_id=book["snapshot_id"],
                   nav=_dollars(nav), cash_weight=f"{remaining}/{nav}", legs=legs)
    packet = targets.build(request)
    _require({r["instrument_id"]:r["target_qty"] for r in packet["quantities"]} == actual
             and Decimal(packet["cash_after_rounding"]) == Decimal(_dollars(output["cash_cents"])),
             "TARGET_RECOMPUTATION")
    return packet


def propose(*, inputs, snapshot, quotes, policy, expected):
    """Rebuild ranking, match independently recorded hashes and recompute cent budgets."""
    ranked = ranking.rank_candidates(**inputs)
    report = allocation.allocate(ranked, snapshot, quotes, policy=policy, expected=expected)
    result = dict(ranking=ranked, allocation=report, packet=None, execution_eligible=False)
    if report["target"] is not None:
        book = allocation.validate_snapshot(snapshot, expected=expected)
        result["packet"] = _request(ranked, report, book, policy)
    return result


def install(db):
    targets.install(db)
    db.execute("CREATE TABLE IF NOT EXISTS main.quant_net_origins "
               "(request_id TEXT PRIMARY KEY NOT NULL, origin_sha256 TEXT NOT NULL)")
    db.execute("""CREATE TABLE IF NOT EXISTS main.quant_net_reviews (
        request_id TEXT PRIMARY KEY, input_sha256 TEXT NOT NULL,
        payload TEXT NOT NULL, output_sha256 TEXT NOT NULL)""")


def verify_budget_members(db, request, portal):
    """S01-09 → S04-X01. Bind the host-pinned Portal revision to the main register.

    The host must freeze the strategy -> registration digest map independently,
    before building the request. Names and budget totals never prove ownership.
    """
    from domains.investment import policy

    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    pin = portal.get("membership_sha256")
    _require(pin is not None, "MISSING_MEMBERSHIP_PIN")
    contracts._hash(pin)
    members = portal["members"]
    _require(type(members) is dict and len(members) == 2, "TWO_STRATEGIES_REQUIRED")
    _require(all(portal[k] == request[k] for k in ("account_id", "mode", "currency")), "SCOPE_MISMATCH")
    _require(db.execute("SELECT 1 FROM main.sqlite_master WHERE name='inv_policy_record' "
                        "AND type='table'").fetchone() is not None, "MISSING_PORTFOLIO_REGISTER")
    at = request["decision_at"]
    bindings, common = {}, None
    for sid, member in members.items():
        key = member["portfolio_id"]
        row = policy.portfolio_at(db, key, at)
        _require(row is not None, "MISSING_PORTFOLIO")
        _require(row["kind"] == "portfolio" and row["key"] == key and row["revision"] == 1
                 and row["strategy_id"] == sid and row["mode"] == request["mode"]
                 and row["account_alias"] == request["account_id"] and row["capacity_ref"]
                 and _time(row["recorded_at"]) <= _time(at), "PORTFOLIO_BINDING")
        scope = dict(owner=row["owner"], account_alias=row["account_alias"],
                     capacity_ref=row["capacity_ref"], mode=row["mode"])
        if common is None:
            common = scope
        _require(scope == common, "PORTFOLIO_OWNERSHIP")
        bindings[sid] = row["sha256"]
    registered = policy.account_members(db, as_of=at, **common)
    _require(len(registered) == len(bindings)
             and {r["strategy_id"]:r["sha256"] for r in registered} == bindings,
             "PORTFOLIO_COVERAGE")
    _require(digest(bindings) == pin, "PORTFOLIO_REVISION")
    return bindings


def _prior_account(request, sid, prior, statement, cutoff):
    """Reconcile each strategy separately, before any quantities are summed."""
    event = prior["packet"]
    expected = prior["expected"]
    checks = prior["checks"]
    _require(all(expected[k] == request[k] for k in ("account_id", "currency", "mode"))
             and expected["strategy_id"] == sid and expected["decision_id"] != request["request_id"]
             and _time(expected["decision_at"]) < cutoff, "NET_PRIOR_SCOPE")
    result = targets.reconcile(event, expected=expected,
                               read=lambda kind, key, symbol: checks[symbol].get(kind))
    _require(result["evidence_complete"] and checks.keys() == {r["instrument_id"] for r in result["rows"]},
             "NET_PRIOR_INCOMPLETE")
    actual, pending = {}, {}
    for item in result["rows"]:
        symbol = item["instrument_id"]
        record = checks[symbol]
        _require(_time(record["book"]["as_of"]) == _time(statement["as_of"]) <= cutoff,
                 "NET_PRIOR_TIME")
        _require(_time(record["order"]["at"]) < _time(expected["valid_until"]), "NET_PRIOR_EXPIRED")
        if item["actual"]:
            actual[symbol] = item["actual"]
        released = strategy_budget._units(record["released_qty"])
        _require(released <= item["unfilled"] and (released > 0) == (record.get("release") is not None), "NET_RELEASE_CONFLICT")
        if released:
            cancel = record["release"]
            _require(cancel["status"] == "confirmed" and cancel["intent_id"] == record["order"]["intent_id"]
                     and strategy_budget._units(cancel["quantity"]) == released
                     and _time(record["fills"]["at"]) <= _time(cancel["at"]) <= _time(statement["as_of"])
                     and _text(cancel["source_ref"]), "NET_RELEASE_CONFLICT")
        remaining = item["unfilled"] - released
        if remaining:
            key = record["order"]["intent_id"]
            _require(key not in pending, "NET_DUPLICATE_PENDING")
            pending[key] = (symbol, record["order"]["side"].upper(), remaining)
    _require(digest(actual) == digest(statement["positions"]), "NET_PRIOR_OWNERSHIP")
    return actual, pending


def _pending_balance(statement, pending, portions):
    reserved = 0
    for part in statement["pending"]:
        key = _text(part["order_id"])
        quantity = strategy_budget._units(part["remaining"], 1)
        cash = strategy_budget._units(part["reserved_cents"])
        _require(pending.pop(key, None) == (part["instrument_id"], part["side"], quantity)
                 and (part["side"] == "BUY") == (cash > 0), "NET_PENDING_OWNER")
        reserved += cash
        portions.setdefault(key, []).append(part)
    _require(not pending and reserved == strategy_budget._units(statement["frozen_cents"])
             and reserved <= statement["cash_cents"], "NET_PENDING_BALANCE")


def _net_member(db, request, account, row, source, cutoff, portions):
    sid = row["strategy_id"]
    statement = source["statement"]
    _require(all(statement[k] == row[k] for k in ("account_id", "currency", "mode", "strategy_id",
                                                 "portfolio_id", "snapshot_id"))
             and digest(statement["version"]) == digest(account["version"])
             and _time(statement["as_of"]) <= _time(statement["available_at"]) <= _time(account["available_at"]) <= cutoff
             and statement["status"] == "reconciled" and _text(statement["source_ref"]), "NET_BOOK_SCOPE")
    actual, pending = _prior_account(request, sid, source["prior"], statement, cutoff)
    _require(strategy_budget._units(statement["cash_cents"]) == strategy_budget._units(row["cash_cents"]),
             "NET_STRATEGY_CASH")
    _pending_balance(statement, pending, portions)

    packet, receipt = source["packet"], source["receipt"]
    target = packet["request"]
    _require(all(target[k] == request[k] for k in ("account_id", "mode", "currency"))
             and target["strategy_id"] == sid and target["decision_id"] == request["request_id"]
             and target["config_id"] == request["policy_ref"] and target["position_id"] == request["snapshot_id"]
             and packet["sha256"] == row["source_ref"] and _time(target["decision_at"]) == cutoff
             and _time(receipt["received_at"]) <= _time(row["available_at"]) <= cutoff
             and _time(target["earliest_execution_at"]) <= _time(request["earliest_execution_at"])
             and _time(row["expires_at"]) <= _time(target["valid_until"]), "NET_TARGET_SCOPE")
    targets.verify(packet, target)
    _target_receipt(db, packet, receipt, cutoff)
    _require(digest(actual) == digest(target["holdings"]), "NET_OPENING_OWNERSHIP")
    positions = {}
    nav = statement["cash_cents"]
    for leg, quantity in zip(target["legs"], packet["quantities"], strict=True):
        symbol = leg["instrument_id"]
        mark = strategy_budget._units(account["prices_cents"][symbol], 1)
        _require(Decimal(leg["price"]) == Decimal(_dollars(mark)), "NET_TARGET_PRICE")
        held = actual.get(symbol, 0)
        nav += held * mark
        positions[symbol] = dict(actual=held, target=quantity["target_qty"], reason=leg["reason"])
    _require(Decimal(target["nav"]) == Decimal(_dollars(nav)), "NET_STRATEGY_NAV")
    _require(digest(positions) == digest(row["positions"]), "NET_STRATEGY_POSITIONS")
    return dict(row, positions=positions, cash_cents=statement["cash_cents"])


def _net_sources(db, request, portal, account, strategies, resolve):
    """The trusted resolver reads a frozen 03 close and the accepted 02 targets for this decision."""
    _require(callable(resolve), "NET_ORIGINS_REQUIRED")
    try:
        cutoff = _time(request["decision_at"])
        host = resolve(request["request_id"], request["decision_at"])
        pin = digest(host)
        _require(host["allowed"] is True and host["purpose"] == "NET_REVIEW"
                 and host["request_sha256"] == digest(request) and _text(host["grant_ref"])
                 and _time(host["available_at"]) <= cutoff < _time(host["valid_until"])
                 and host["portal_sha256"] == digest(portal) and host["account_sha256"] == digest(account)
                 and host["source_sha256"] == digest(host["sources"]), "NET_SOURCE_AUTHORITY")
        originals = host["sources"]
        _require(originals.keys() == portal["members"].keys() == {r["strategy_id"] for r in strategies}
                 and len(strategies) == len(originals) == 2, "NET_MEMBER_COVERAGE")
        portions = {}
        rebuilt = [_net_member(db, request, account, row, originals[row["strategy_id"]], cutoff, portions)
                   for row in strategies]
        _require(len(portions) == len(account["pending"])
                 and set(portions) == {o["order_id"] for o in account["pending"]}, "NET_PENDING_COVERAGE")
        for master in account["pending"]:
            parts = portions[master["order_id"]]
            for field in ("remaining", "reserved_cents"):
                _require(sum(p[field] for p in parts) == strategy_budget._units(master[field]),
                         "NET_PENDING_TOTAL")
            rest = {k: v for k, v in master.items() if k not in ("remaining", "reserved_cents")}
            _require(all({k: v for k, v in p.items() if k not in ("remaining", "reserved_cents")} == rest
                         for p in parts), "NET_PENDING_TERMS")
        _require(sum(o["reserved_cents"] for o in account["pending"]) == account["frozen_cents"],
                 "NET_PENDING_BALANCE")
        _require(digest(host) == pin, "NET_SOURCE_CHANGED")
        return rebuilt, pin
    except (AttributeError, KeyError, TypeError, IndexError, ArithmeticError, sqlite3.Error) as exc:
        raise ValueError("NET_SOURCE_INCOMPLETE") from exc


def net_review(db, request, *, portal, account, strategies, resolve=None):
    """Register only after confirming the separate books. Recheck the originals before release."""
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    from domains.investment import policy
    key = _text(request["request_id"])
    fingerprint = digest([request, portal, account, strategies])
    with policy._registration(db):
        verify_budget_members(db, request, portal)
        previous = db.execute("SELECT input_sha256 FROM main.quant_net_reviews WHERE request_id=?", (key,)).fetchone()
        _require(previous is None or previous[0] == fingerprint, "NET_REQUEST_CONFLICT")
        original = db.execute("SELECT origin_sha256 FROM main.quant_net_origins WHERE request_id=?", (key,)).fetchone()
        _require((original is None) == (previous is None), "NET_ORPHAN_RECEIPT")
        rebuilt, pin = _net_sources(db, request, portal, account, strategies, resolve)
        _require(original is None or original[0] == pin, "NET_ORIGIN_CONFLICT")
        plan = netting.net_targets(request, portal=portal, account=account, strategies=rebuilt)
        db.execute("INSERT INTO main.quant_net_reviews VALUES (?,?,?,?) ON CONFLICT(request_id) DO NOTHING",
                   (key, fingerprint, json.dumps(plan, sort_keys=True), digest(plan)))
        db.execute("INSERT INTO main.quant_net_origins VALUES (?,?) ON CONFLICT(request_id) DO NOTHING", (key, pin))
        _require(_net_sources(db, request, portal, account, strategies, resolve)[1] == pin
                 and digest([request, portal, account, strategies]) == fingerprint, "NET_SOURCE_CHANGED")
        verify_budget_members(db, request, portal)
        saved = db.execute("SELECT r.input_sha256,r.payload,r.output_sha256,o.origin_sha256 "
                           "FROM main.quant_net_reviews r JOIN main.quant_net_origins o USING(request_id) "
                           "WHERE r.request_id=?", (key,)).fetchone()
        _require(saved is not None, "NO_NET_RECEIPT")
        known, data, proof, stored_pin = saved
        _require(known == fingerprint and stored_pin == pin, "NET_REQUEST_CONFLICT")
        _require(digest(json.loads(data)) == proof == digest(plan), "NET_RESULT_CONFLICT")
    return plan


def read_net_receipt(db, planning, *, origin, expected_origin):
    """Rebuild the snapshot from a separately pinned NET_REVIEW archive, never from its SQL row.

    The caller owns the read transaction and the archive pin, including for carried orders.
    Historical review does not renew a grant or authorize execution.
    """
    _require(db.in_transaction, "SNAPSHOT_TRANSACTION_REQUIRED")
    request = planning["request"]
    key = _text(request["request_id"])
    portal, account, strategies = (planning[k] for k in ("portal", "account", "strategies"))
    cur = db.cursor()
    cur.row_factory = None
    try:
        for table in ("quant_net_reviews", "quant_net_origins"):
            _require(cur.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name=?",
                                 (table,)).fetchone() is not None, "NET_REGISTER_MISSING")
        rows = cur.execute("SELECT input_sha256,payload,output_sha256 FROM main.quant_net_reviews "
                           "WHERE request_id=?", (key,)).fetchmany(2)
        _require(len(rows) == 1, "NO_NET_RECEIPT")
        fingerprint, payload, output = rows[0]
        _require(fingerprint == digest([request, portal, account, strategies]), "NET_INPUT_CONFLICT")
        verify_budget_members(db, request, portal)
        originals = cur.execute("SELECT origin_sha256 FROM main.quant_net_origins "
                                "WHERE request_id=?", (key,)).fetchmany(2)
        _require(len(originals) == 1, "NO_NET_ORIGIN")
        _require(type(origin) is dict and digest(origin) == expected_origin == originals[0][0],
                 "NET_ORIGIN_CONFLICT")
        rebuilt, pin = _net_sources(db, request, portal, account, strategies, lambda *_: origin)
        plan = netting.net_targets(request, portal=portal, account=account, strategies=rebuilt)
        _require(digest(plan) == output == digest(json.loads(payload))
                 and plan["status"] == "ok" and plan["execution_eligible"] is False,
                 "NET_RECEIPT_CONFLICT")
        _require(pin == expected_origin == digest(origin) and db.in_transaction, "NET_SOURCE_CHANGED")
        return plan, output
    except (sqlite3.Error, TypeError, KeyError, json.JSONDecodeError, UnicodeError) as exc:
        raise ValueError("NET_REGISTER_INCOMPLETE") from exc


def read_prior_net_receipt(db, run, cycle, *, expected_cycle):
    """The host's independent prior-cycle digest covers both planning and its archived grant."""
    _require(digest(cycle) == expected_cycle, "PRIOR_UNVERIFIED_OR_REVISED")
    _require(run == cycle["planning"]["request"]["request_id"] and "origin" in cycle, "PRIOR_NET_ORIGIN")
    return read_net_receipt(db, cycle["planning"], origin=cycle["origin"],
                            expected_origin=digest(cycle["origin"]))


def _strategy_books(db, request, books):
    """D11 requires a settled evidence trail for each strategy, not a return inferred from fills."""
    cutoff = _time(request["decision_at"])
    portal = books["portal"]
    members = verify_budget_members(db, request, portal)
    _require(books["sources"].keys() == members.keys(), "STRATEGY_BOOK_COVERAGE")
    _require(_text(books["snapshot_id"]) and _time(books["available_at"]) <= cutoff
             and _time(portal["published_at"]) <= _time(portal["available_at"])
             <= _time(portal["read_at"]) <= cutoff < _time(portal["expires_at"])
             and portal["status"] == "effective", "STRATEGY_BOOK_TIME")
    seen, output = set(), {}
    for sid, source in books["sources"].items():
        statement, prior = source["statement"], source["prior"]
        _require(all(statement[k] == request[k] for k in ("account_id", "currency", "mode"))
                 and statement["strategy_id"] == sid
                 and statement["portfolio_id"] == portal["members"][sid]["portfolio_id"]
                 and statement["snapshot_id"] == books["snapshot_id"]
                 and statement["status"] == "reconciled"
                 and _time(statement["as_of"]) <= _time(statement["available_at"])
                 <= _time(books["available_at"]), "STRATEGY_BOOK_SCOPE")
        strategy_budget._units(statement["version"], 1)
        ref = _text(statement["source_ref"])
        _require(ref not in seen, "STRATEGY_BOOK_REUSED")
        seen.add(ref)
        received = source["receipt"]
        _target_receipt(db, prior["packet"], received, _time(received["received_at"]))
        positions, pending = _prior_account(request, sid, prior, statement, cutoff)
        _require(all(_time(received["received_at"]) <= _time(item["receipt"]["at"])
                     for item in prior["checks"].values()), "STRATEGY_RECEIPT_TIME")
        cash = strategy_budget._units(statement["cash_cents"])
        _pending_balance(statement, pending, {})
        for order in statement["pending"]:
            _require(order["account_id"] == request["account_id"] and order["status"] in ("open", "partial")
                     and _time(order["available_at"]) <= _time(statement["available_at"])
                     and cutoff < _time(order["expires_at"]), "STRATEGY_PENDING_TIME")
        output[sid] = dict(portfolio_sha256=members[sid], target_sha256=prior["packet"]["sha256"],
                           decision_id=prior["expected"]["decision_id"], positions=positions,
                           cash_cents=cash, frozen_cents=statement["frozen_cents"],
                           as_of=statement["as_of"], source_sha256=digest(source))
    return output


def review_strategy_inputs(db, *, use, request_id, read_at, resolve, read_books, resolve_input):
    """Read-only S04-14 prerequisite for combined research. The host pins separate original sources.

    Individual view and risk reviews remain independently useful. Only this combined
    review includes prior reconciliation evidence. It never issues a portfolio target.
    """
    _require(use in ("S04-X02", "S04-X03") and db.in_transaction, "STRATEGY_REVIEW_SCOPE")
    _text(request_id)
    _require(all(map(callable, (resolve, read_books, resolve_input))), "STRATEGY_SOURCES_REQUIRED")
    at = _time(read_at)
    writes = db.total_changes

    def load():
        grant = resolve(use, request_id, read_at)
        pin = digest(grant)
        request = grant["request"]
        strategy_budget._scope(request)
        cutoff = _time(request["decision_at"])
        _require(grant["purpose"] == use and grant["allowed"] is True and _text(grant["grant_ref"])
                 and request["request_id"] == request_id and _time(grant["available_at"]) <= cutoff
                 <= at < _time(grant["valid_until"]), "STRATEGY_AUTHORITY")
        books = read_books(grant["book_ref"], request["decision_at"], read_at)
        _require(books["snapshot_id"] == _text(grant["book_ref"]) and digest(books) == grant["books_sha256"],
                 "STRATEGY_BOOK_VERSION")
        verified = _strategy_books(db, request, books)
        _require(digest(grant) == pin and digest(books) == grant["books_sha256"], "STRATEGY_SOURCE_CHANGED")
        return grant, pin, verified

    try:
        grant, pin, verified = load()
        request = grant["request"]
        if use == "S04-X02":
            def scores(key, when):
                source = resolve_input(key, when)
                _require(source["scores"]["strategy_id"] == grant["strategy_id"], "STRATEGY_SCORE_OWNER")
                return source

            review = review_view_fusion(db, request_id=request_id, read_at=read_at, resolve=scores)
            _require(review["grant_sha256"] == grant["input_sha256"]
                     and review["result"]["request"] == request
                     and _text(grant["strategy_id"]) in verified, "STRATEGY_SCORE_SOURCE")
        else:
            inputs = grant["inputs"]
            _require(inputs["request"] == request and set(inputs["estimates"]["returns"]) == verified.keys()
                     and digest(inputs) == grant["input_sha256"], "STRATEGY_MODEL_SOURCE")
            review = review_delivery(db, use="risk", receipt_id=_text(grant["receipt_id"]),
                                     as_of=request["decision_at"], read_at=read_at,
                                     inputs=inputs, resolve=resolve_input)
            _require(review["snapshot_sha256"] == grant["snapshot_sha256"]
                     and review["result"]["request"] == request, "STRATEGY_RISK_SOURCE")
        _require(digest(grant) == pin, "STRATEGY_SOURCE_CHANGED")
        _, current, check = load()
        _require(current == pin and verified == check and db.in_transaction
                 and writes == db.total_changes, "STRATEGY_SOURCE_CHANGED")
        return dict(use=use, grant_sha256=pin, books_sha256=grant["books_sha256"], prior=verified,
                    review=review, review_sha256=digest(review), execution_eligible=False)
    except (KeyError, TypeError, AttributeError, sqlite3.Error, IndexError, ArithmeticError) as exc:
        raise ValueError("INCOMPLETE_STRATEGY_SOURCES") from exc


def _delivery_pair(db, receipt_id, body, sha, at):
    """Validate the two control rows against the independently supplied full packet."""
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    cur = db.cursor()
    cur.row_factory = sqlite3.Row
    _require(
        not cur.execute(
            "SELECT 1 FROM temp.sqlite_master WHERE name='control_contracts' COLLATE NOCASE"
        ).fetchone()
        and cur.execute(
            "SELECT 1 FROM main.sqlite_master WHERE name='control_contracts' AND type='table'"
        ).fetchone(),
        "CONTROL_REGISTER",
    )
    rec = contracts._lookup(cur, "receive", receipt_id)
    receipt = contracts._read(rec)
    key = _text(receipt["transfer_id"])
    src = contracts._lookup(cur, "send", key)
    sent = contracts._read(src)
    envelope = dict(
        transfer_id=key,
        sender="05",
        receiver="02",
        object_type="DataSnapshot",
        schema_version=body["schema_version"],
        run_id=body["run_id"],
        as_of=body["as_of"],
        source_ref="sha256:" + sha,
        data=body["data"],
    )
    pin = digest(envelope)
    wire = dict(envelope, digest=pin)
    request = dict(transfer_id=key, receipt_id=receipt_id, receiver="02", packet=wire)
    _require(
        src["seq"] < rec["seq"]
        and rec["transfer_id"] == src["transfer_id"] == key
        and src["request_sha256"] == pin
        and rec["request_sha256"] == digest(request)
        and sent["packet"] == wire
        and sent["status"] == "sent"
        and receipt["status"] == "received"
        and receipt["receipt_id"] == receipt_id
        and receipt["digest"] == receipt["expected_digest"] == pin
        and receipt["observed_sha256"] == digest(wire)
        and receipt["scope"] == "local_inbox"
        and all(receipt[k] == wire[k] for k in contracts.COMMON | {"sender", "receiver", "object_type"}),
        "UNPAIRED_DELIVERY",
    )
    _require(
        _time(body["as_of"]) <= _time(sent["recorded_at"]) <= _time(receipt["recorded_at"]) <= _time(at),
        "DELIVERY_TIME",
    )
    return sent, receipt


def _raw_close(cell, target, fields, observed_at):
    """Reproduce the licensed unadjusted USD close exactly, without rounding or reapplying actions."""
    _require({"closeunadj", "actions"} <= set(fields), "QUOTE_SOURCE_LICENSE")
    _require(type(cell) is dict and set(cell) == {
        "field", "adjustment", "unit", "currency", "value", "actions", "observed_at"
    } and cell["field"] == "closeunadj" and cell["unit"] == "per_share"
        and type(cell["value"]) is str and _time(cell["observed_at"]) == _time(observed_at),
        "QUOTE_CLOSE_SOURCE")
    price = point_in_time.price_semantics(cell)
    _require(price["usable"] and price["adjustment"] == "raw" and price["currency"] == "USD"
             and "execution" in price["uses"]
             and all(_time(a["effective_at"]) <= _time(observed_at) for a in price["actions"]),
             "QUOTE_CLOSE_BASIS")
    with localcontext() as ctx:
        ctx.prec = 260  # price_semantics bounds the source token at 256 characters
        _require(Decimal(price["value"]) * 100 == Decimal(target["value"]), "QUOTE_ORIGINAL_MISMATCH")


def _verify_quote_originals(body, grant, observed_at):
    """Reassemble each security from its pinned batches. No positional matching or inferred transforms."""
    plan = body["plan"]
    transform = plan["versions"]["transform"]
    _require(transform in ("fixed", "raw-close-usd-v1"), "QUOTE_DERIVATION_REQUIRED")
    rows = {row["security_id"]: row for row in body["records"]}
    seen = {sid: set() for sid in rows}
    expected = {key: set() for key in plan["inputs"]}
    for sid, row in rows.items():
        for batch in row["batch_ids"]:
            expected[batch].add(sid)
    for batch, pending in expected.items():
        try:
            originals = json.loads(grant["sources"][batch], object_pairs_hook=_unique)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise ValueError("UNREADABLE_QUOTE_ORIGINAL") from exc
        _require(type(originals) is list and len(originals) == len(pending), "QUOTE_ORIGINAL_COVERAGE")
        fields = grant["licenses"][plan["inputs"][batch]["license_id"]]["fields"]
        for original in originals:
            _require(type(original) is dict and type(original.get("security_id")) is str
                     and original["security_id"] in pending, "QUOTE_ORIGINAL_MISMATCH")
            sid = original["security_id"]
            pending.remove(sid)
            row = rows[sid]
            values = original.get("values")
            _require(type(values) is dict and values and original == dict(row, batch_ids=[batch], values=values),
                     "QUOTE_ORIGINAL_MISMATCH")
            for key, cell in values.items():
                convert = transform == "raw-close-usd-v1" and key == "closeunadj"
                field = "raw_price_cents" if convert else key
                _require(field in row["values"] and field not in seen[sid]
                         and (transform == "fixed" or key in ("volume", "closeunadj")),
                         "QUOTE_ORIGINAL_MISMATCH")
                target = row["values"][field]
                if convert:
                    _raw_close(cell, target, fields, observed_at)
                else:
                    _require(digest(cell) == digest(target), "QUOTE_ORIGINAL_MISMATCH")
                seen[sid].add(field)
    _require(all(keys == rows[sid]["values"].keys() for sid, keys in seen.items()), "QUOTE_ORIGINAL_MISMATCH")


def _read_delivery(db, grant, use, receipt_id, at, read_at, inputs):
    terms = delivery_terms(grant, read_at, receiver="02", reason="DELIVERY_GRANT")
    plan = grant["plan"]
    _require(plan["mode"] == "replay" and plan["allow_gaps"] is False, "DELIVERY_COVERAGE")
    _require(
        plan["purpose"] == grant["purpose"] and plan["purpose"] != "RETURN_LABELS", "DELIVERY_PURPOSE"
    )
    sha = grant["expected_sha256"]
    projection = digest([use, receipt_id, sha, at, inputs])
    _require(grant["projection_sha256"] == projection, "DELIVERY_PROJECTION")
    checked = snapshots.receive_snapshot(
        grant["packet"],
        receiver="02",
        expected_sha256=sha,
        plan=plan,
        sources=grant["sources"],
        licenses=grant["licenses"],
        now=read_at,
    )
    _require(checked["accepted"], checked["reason"])
    body = json.loads(checked["packet"])
    if use == "proposal":
        _verify_quote_originals(body, grant, inputs["quotes"]["observed_at"])
    sent, receipt = _delivery_pair(db, receipt_id, body, sha, at)
    for license_id in {row["license_id"] for row in plan["inputs"].values()}:
        _require(
            _time(grant["licenses"][license_id]["valid_from"]) <= _time(sent["recorded_at"]),
            "DELIVERY_LICENSE_TIME",
        )
    _require(
        all(_time(r["available_at"]) <= _time(r["ingested_at"]) for r in body["records"]), "DELIVERY_TIME"
    )
    max_age = timedelta(seconds=plan["rules"]["max_age_seconds"])
    _require(
        all(_time(at) - _time(r["available_at"]) <= max_age for r in body["records"]), "STALE_DELIVERY"
    )
    proof = dict(
        receipt_id=receipt_id,
        delivery_sha256=digest([sent, receipt]),
        snapshot_sha256=sha,
        terms_sha256=terms,
        projection_sha256=projection,
        received_at=receipt["recorded_at"],
        use=use,
        snapshot_id=plan["snapshot_id"],
        purpose=plan["purpose"],
        as_of=at,
        versions=checked["versions"],
        execution_eligible=False,
    )
    return body, proof


def _match_pool(body, scope, members, excluded):
    plan = body["plan"]
    _require(
        plan["versions"]["dataset_commit"] == scope["data_version"]
        and plan["versions"]["universe_version"] == scope["version"],
        "POOL_VERSION",
    )
    states = dict.fromkeys(members, "eligible")
    states.update(dict.fromkeys(excluded, "ineligible"))
    _require(states == plan["eligibility"] and set(states) == set(scope["candidate_ids"]), "POOL_COVERAGE")


def _project_delivery(use, body, proof, inputs):
    at = proof["as_of"]
    fields = {
        name: (rule["unit"], rule["currency"]) for name, rule in body["plan"]["rules"]["fields"].items()
    }
    if use == "pool":
        _require(fields == {"price": ("per_share", "USD")}, "POOL_SEMANTICS")
        pool = factors.historical_pool(**inputs, as_of=at, replay=True)
        _require(not pool["limits"] and not pool["unknown"], "POOL_COVERAGE")
        _match_pool(body, inputs["scope"], pool["members"], [r["security_id"] for r in pool["excluded"]])
        return pool
    if use == "risk":
        # The model host attests the derivation. Do not treat individual stock returns
        # as strategy estimates or infer an approved model from a snapshot alone.
        _require(fields == {"trailing_return": ("ratio", "none")}, "RISK_SEMANTICS")
        estimates = inputs["estimates"]
        _require(
            inputs["request"]["decision_at"] == at
            and estimates["source_ref"] == proof["snapshot_id"]
            and _time(body["as_of"]) <= _time(estimates["window_end"])
            and _time(proof["received_at"]) <= _time(estimates["published_at"]),
            "RISK_INPUT_TIME",
        )
        return strategy_budget.optimize_strategies(**inputs)
    _require(
        fields == {"raw_price_cents": ("cents_per_share", "USD"), "volume": ("shares", "none")},
        "QUOTE_SEMANTICS",
    )
    source, quotes = inputs["inputs"], inputs["quotes"]
    _require(
        source["plan"]["as_of"] == at
        and all(_time(quotes["observed_at"]) <= _time(row["published_at"]) for row in body["records"])
        and _time(proof["received_at"]) <= _time(quotes["available_at"]),
        "QUOTE_INPUT_TIME",
    )
    market = source["market"]
    snap, symbols, excluded, review = ranking._universe(market, at)
    _require(not review and not snap["unknown"], "POOL_COVERAGE")
    _match_pool(body, market["scope"], symbols, excluded)
    prices = {r["security_id"]: r["values"] for r in body["records"]}
    _require(set(prices) == {r["instrument_id"] for r in quotes["rows"]}, "QUOTE_COVERAGE")
    for row in quotes["rows"]:
        cells = prices[row["instrument_id"]]
        for key, name in (("price_cents", "raw_price_cents"), ("volume", "volume")):
            _require(type(row[key]) is int and Decimal(cells[name]["value"]) == row[key], "QUOTE_CONTENT")
    return propose(**inputs)


def review_view_fusion(db, *, request_id, read_at, resolve, citations=None):
    """Resolve a host-bound S04-X02 run. A replay never authorizes a new portfolio target."""
    _text(request_id)
    at = _time(read_at)

    def load():
        host = resolve(request_id, read_at)
        strategy_budget._fields(host, "purpose allowed grant_ref request scores policy available_at valid_until "
                                "request_sha256", optional="")
        request = host["request"]
        _require(host["purpose"] == "VIEW_FUSION" and host["allowed"] is True
                 and _text(host["grant_ref"]) and request["request_id"] == request_id
                 and digest(request) == host["request_sha256"], "VIEW_FUSION_AUTHORITY")
        _require(_time(host["available_at"]) <= _time(request["decision_at"]) <= at
                 < _time(host["valid_until"]), "VIEW_FUSION_TIME")
        return host, digest(host)

    try:
        host, pin = load()
        result = strategy_budget.fuse_views(host["request"], scores=host["scores"], policy=host["policy"],
                                            db=db, citations=citations)
        current, checked = load()
        _require(pin == checked == digest(host), "VIEW_FUSION_CHANGED")
        rows, handoff = strategy_budget._registered_views(
            db, current["policy"], strategy_budget._scope(current["request"]), citations)
        _require(digest(rows) == result["history_sha256"] and handoff == result["handoff_sha256"]
                 and digest(current) == pin, "VIEW_FUSION_CHANGED")
        return dict(result=result, result_sha256=digest(result), grant_ref=host["grant_ref"],
                    grant_sha256=pin, read_at=read_at, execution_eligible=False)
    except (KeyError, AttributeError, TypeError, sqlite3.Error) as exc:
        raise ValueError("INCOMPLETE_VIEW_FUSION") from exc


def review_delivery(db, *, use, receipt_id, as_of, read_at, inputs, resolve):
    """D09-13 read-only review for pool, proposal or risk. No publication or orders.

    The trusted host resolves (use, receipt_id, as_of, read_at) outside the request.
    It must supply the original packet, plan, bytes, current licenses, purpose,
    valid_until and two independent pins. expected_sha256 pins the complete packet.
    projection_sha256 pins [use, receipt_id, expected_sha256, as_of, inputs] after
    upstream review of the exact derivation, including the model for risk.
    Lower-level pure calculations do not issue this evidence.
    """
    _require(use in ("pool", "proposal", "risk"), "DELIVERY_USE")
    _require(_time(as_of) <= _time(read_at), "DELIVERY_TIME")

    def load():
        grant = resolve(use, receipt_id, as_of, read_at)
        return _read_delivery(db, grant, use, receipt_id, as_of, read_at, inputs)

    try:
        body, proof = load()
        result = _project_delivery(use, body, proof, inputs)
        _require(load()[1] == proof, "DELIVERY_CHANGED")
        return dict(proof, result=result, result_sha256=digest(result))
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("INCOMPLETE_DELIVERY") from exc


def _registered_score(db, batch, archive, permit, read_at):
    """Match the exact date/component of a D00-11 batch to the F03 score details."""
    if not isinstance(archive, dict) or "registry_sha256" not in permit:
        raise ValueError("MISSING_BATCH_REGISTRATION")
    receipt, rows = batch_registry.verified_rows(
        db, archive["payload"], receipt_sha256=permit["registry_sha256"],
        now=_time(read_at).isoformat())
    details = archive["details"]
    _require(digest(details) == batch["detail_digest"], "SCORE_DETAILS_CONFLICT")
    definition = batch["definition"]
    component = _text(permit["component"])
    route = (batch["observation_date"], definition["factor_id"], component, definition["formula_version"])
    originals = {r["security_id"]: r for r in rows
                 if tuple(r[k] for k in batch_registry.KEY[1:]) == route}
    scores = {r["instrument_id"]: r for r in batch["rows"]}
    _require(originals and originals.keys() == details.keys() == scores.keys() == batch["members"].keys(),
             "BATCH_KEY_COVERAGE")
    for sid, row in originals.items():
        detail = details[sid]
        _require(_time(row["cutoff_utc"]) == _time(batch["as_of"]), "BATCH_CUTOFF")
        if row["state"] in batch_registry.FINITE:
            _require(detail["raw_value"] is not None
                     and Decimal(str(row["raw_value"])) == Decimal(detail["raw_value"]), "BATCH_VALUE")
            _require(_time(row["available_utc"]) <= _time(scores[sid]["signal_available_at"])
                     <= _time(batch["as_of"]), "BATCH_AVAILABILITY")
        else:
            _require(row["state"] == "RULE_NULL" and detail["raw_value"] is None
                     and scores[sid]["score"] is None and detail["reason"] == scores[sid]["missing_reason"],
                     "BATCH_NULL_STATE")
        value = detail["processed_value"]
        with localcontext(factors._CONTEXT):
            expected = format(Decimal(value), ".6f") if value is not None else None
        _require(detail["valid"] is (expected is not None) and expected == scores[sid]["score"],
                 "BATCH_SCORE_CONFLICT")
    return dict(batch_id=receipt["batch_id"], receipt_id=receipt["receipt_id"],
                receipt_sha256=permit["registry_sha256"], component=component,
                observation_date=batch["observation_date"], matched_keys=len(originals),
                source_run=receipt["evidence_links"]["run_id"], registered_at=receipt["registered_at"],
                full_scope_accepted=False, business_adopted=False)


def _score_reviews(db, inputs, manifests, rights, checkpoint, read_at, registry):
    """Rebuild the wire scores from F03 originals, independently of the target."""
    from . import evaluation

    records = inputs["batches"]
    keys = {row["batch_id"] for row in records}
    _require(type(manifests) is dict and type(rights) is dict and keys
             and len(keys) == len(records) and keys == manifests.keys() == rights.keys(), "SCORE_COVERAGE")
    _require(type(registry) is dict and registry.keys() == keys, "MISSING_BATCH_REGISTRATION")
    proofs = {}
    for row in records:
        key = row["batch_id"]
        manifest, permit = manifests[key], rights[key]
        batch, revoked = manifest["batch"], permit["withdrawn_at"]
        _require(permit["batch_sha256"] == manifest["expected_sha256"] == batch["sha256"], "SCORE_REVISION")
        _require(_time(permit["valid_from"]) <= _time(inputs["plan"]["as_of"]) <= checkpoint
                 < min(_time(batch["valid_until"]), _time(permit["valid_until"]))
                 and (revoked is None or checkpoint < _time(revoked)), "SCORE_WITHDRAWN_OR_EXPIRED")
        _require(digest(factors.score_manifest(**manifest)) == digest(row), "SCORE_SOURCE_CONFLICT")
        review = evaluation.review_handoff(batch, as_of=inputs["plan"]["as_of"])
        _require(review["batch_digest"] == batch["sha256"], "SCORE_REVISION")
        visible = revoked if revoked is not None and _time(revoked) <= _time(read_at) else None
        registration = _registered_score(db, batch, registry[key], permit, read_at)
        proofs[key] = dict(registration=registration, batch_sha256=batch["sha256"],
                           manifest_sha256=digest(row), withdrawn_at=visible,
                           disposition=review["disposition"], label_gaps=review["label_gaps"])
    return proofs


def _target_receipt(db, packet, receipt, checkpoint):
    cur = db.cursor()
    cur.row_factory = None
    saved = cur.execute("SELECT packet_sha256,body,body_sha256 FROM main.quant_targets WHERE intent_key=?",
                        (packet["intent_key"],)).fetchone()
    _require(saved is not None, "MISSING_TARGET_RECEIPT")
    _require(saved[0] == packet["sha256"] == receipt["target_sha256"]
             and saved[2] == digest(json.loads(saved[1])) == digest(dict(packet=packet, receipt=receipt))
             and receipt["intent_key"] == packet["intent_key"] and receipt["execution_eligible"] is False
             and receipt["status"] == "received_for_risk_review", "TARGET_RECEIPT_CONFLICT")
    _require(_time(packet["request"]["decision_at"]) <= _time(receipt["received_at"])
             <= checkpoint < _time(packet["request"]["valid_until"]), "TARGET_RECEIPT_TIME")


def _scored_period(db, record, slot, scope, grant, read_at, resolve_delivery, research_host):
    at, checkpoint = slot["decision_at"], _time(slot["checkpoint"])
    _require(type(grant) is dict and grant["purpose"] == "target_review"
             and _time(read_at) < _time(grant["read_until"]), "SCORE_GRANT")
    pin = grant["record_sha256"]
    _require(pin == digest(record), "PERIOD_REVISION")
    proposal = record["proposal"]
    inputs = proposal["inputs"]
    plan = inputs["plan"]
    _require(plan["period_id"] == slot["period_id"] and plan["run_id"] == slot["decision_id"]
             and _time(plan["as_of"]) == _time(at), "WRONG_PERIOD")
    _require(all(plan[k] == v for k, v in scope.items()), "WINDOW_SCOPE")
    refs = record["references"]
    if plan["route"] == "quant":
        _require(inputs["research"] is None and refs == {}, "UNEXPECTED_RESEARCH")
    else:
        _require(research_host and refs and len(set(refs.values())) == len(refs), "RESEARCH_COVERAGE")
        def checked_terms(identifier, version, decision):
            terms = research_host["review_terms"](identifier, version, decision)
            _require(type(terms) is dict and all(terms.get(k) == scope[k] for k in
                     ("account_id", "portfolio_id", "strategy_id", "mode", "currency"))
                     and checkpoint < _time(terms["valid_until"]), "RESEARCH_TERMS_SCOPE")
            return terms

        original = inputs["research"]
        cur = db.cursor()
        cur.row_factory = sqlite3.Row
        for ref in refs.values():
            received = contracts._read(contracts._lookup(cur, "receive", ref))
            _require(received["run_id"] == plan["run_id"], "RESEARCH_RUN_CONFLICT")
        for when in (at, slot["checkpoint"]):
            cards = research_snapshot(db, portfolio_id=plan["portfolio_id"], references=refs,
                                      as_of=when, read_at=read_at, source_ref=original["source_ref"],
                                      **dict(research_host, review_terms=checked_terms))
            _require(digest(cards["cards"]) == digest(original["cards"]), "RESEARCH_REVISION")
    proofs = _score_reviews(db, inputs, record["manifests"], grant["scores"], checkpoint, read_at,
                            record.get("registry"))
    delivery = review_delivery(db, use="proposal", receipt_id=_text(record["delivery_id"]),
                               as_of=at, read_at=read_at, inputs=proposal, resolve=resolve_delivery)
    result = delivery["result"]
    packet = result["packet"]
    _require(packet and digest(packet) == digest(record["packet"]), "TARGET_MISMATCH")
    _target_receipt(db, packet, record["receipt"], checkpoint)
    _require(digest(record) == pin, "PERIOD_REVISION")
    proof = dict(record_sha256=pin, scores=proofs, selected=result["ranking"]["selected"],
                 position_id=proposal["snapshot"]["snapshot_id"], position_source=proposal["snapshot"]["source_ref"],
                 policy_sha256=digest(proposal["policy"]), delivery_sha256=delivery["delivery_sha256"],
                 snapshot_sha256=delivery["snapshot_sha256"], target_sha256=packet["sha256"],
                 receipt_sha256=digest(record["receipt"]), ranking_sha256=digest(result["ranking"]))
    proof.update(delivery_proof_sha256=digest({k: v for k, v in delivery.items()
                                              if k not in ("result", "result_sha256")}),
                 versions=delivery["versions"], config_id=plan["config_id"],
                 **{k: result["ranking"][k] for k in ("coverage", "missing", "excluded", "universe_sha256")})
    return dict(request=packet["request"], packet=packet), proof


def review_scored_window(db, *, schedule, scope, expected_sha256, read_at, read, resolve,
                         resolve_delivery, research_host=None):
    """Read F03-07 → S04-15 in one host transaction. No use or execution is authorized.

    The host pins [scope, schedule] independently, reads the original period record
    by decision ID and resolves current read rights plus historical score permits
    outside that record. The checkpoint is the historical recheck, not today's clock.
    Each score permit binds the host's D00-11 receipt digest and component.
    record["registry"] supplies decoded originals and F03 details by score batch.
    Coverage measures source-to-target consistency only, never adoption or returns.
    """
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    _require(digest([scope, schedule]) == expected_sha256, "WINDOW_REVISION")
    contracts._fields(scope, ("account_id", "portfolio_id", "strategy_id", "mode", "currency", "route"))
    _require(scope["route"] in ("quant", "joint"), "WINDOW_SCOPE")
    _require(type(schedule) is list and schedule, "EMPTY_WINDOW")
    by_key, periods, goals, proofs = {}, set(), [], {}
    for slot in schedule:
        contracts._fields(slot, ("decision_id", "decision_at", "request_sha256", "period_id", "checkpoint"))
        key, period = _text(slot["decision_id"]), _text(slot["period_id"])
        _require(period not in periods and key not in by_key, "DUPLICATE_PERIOD")
        _require(_time(slot["decision_at"]) <= _time(slot["checkpoint"]) <= _time(read_at), "WINDOW_TIME")
        periods.add(period)
        by_key[key] = slot
        goals.append({k: slot[k] for k in ("decision_id", "decision_at", "request_sha256")})

    def checked(key):
        try:
            record = read(key)
            _require(record is not None, "MISSING_PERIOD")
            grant = resolve(key, read_at)
            before = digest(grant)
            evidence, proof = _scored_period(db, record, by_key[key], scope, grant, read_at,
                                             resolve_delivery, research_host)
            _require(digest(resolve(key, read_at)) == before, "SCORE_GRANT_CHANGED")
            proofs[key] = proof, before
            return evidence
        except (AttributeError, IndexError, OverflowError, InvalidOperation, sqlite3.Error) as exc:
            raise ValueError("PERIOD_SOURCE_ERROR") from exc

    result = targets.audit_window(goals, checked)
    _require(db.in_transaction and digest([scope, schedule]) == expected_sha256, "WINDOW_REVISION")

    def gap(row, error):
        row.pop("target", None)
        row.update(status="gap", reason=str(error) or type(error).__name__)

    def reviewable():
        return (row for row in result["periods"] if row["status"] == "verified_contract")

    # Later slots may have changed a grant, original, or data delivery for an earlier slot.
    for row in reviewable():
        key = row["decision_id"]
        try:
            proof, grant_pin = proofs[key]
            record = read(key)
            _require(record is not None and digest(record) == proof["record_sha256"], "PERIOD_REVISION")
            ref = record["delivery_id"]
            grant = resolve_delivery("proposal", ref, row["decision_at"], read_at)
            _, delivery = _read_delivery(db, grant, "proposal", ref, row["decision_at"], read_at,
                                         record["proposal"])
            _require(digest(delivery) == proof["delivery_proof_sha256"], "DELIVERY_CHANGED")
            _require(digest(resolve(key, read_at)) == grant_pin, "SCORE_GRANT_CHANGED")
            _require(digest(record) == proof["record_sha256"], "PERIOD_REVISION")
            _target_receipt(db, record["packet"], record["receipt"], _time(by_key[key]["checkpoint"]))
        except (KeyError, ValueError, TypeError, OSError, AttributeError, IndexError,
                OverflowError, sqlite3.Error) as exc:
            gap(row, exc)

    # Read the main registry last, with no further host callbacks.
    for row in result["periods"]:
        key = row["decision_id"]
        slot = by_key[key]
        row.update(period_id=slot["period_id"], checkpoint=slot["checkpoint"])
        if row["status"] != "verified_contract":
            continue
        proof, _ = proofs[key]
        try:
            for score in proof["scores"].values():
                saved = score["registration"]
                current = batch_registry.handle(db, "get", {"batch_id": saved["batch_id"]},
                                                now=_time(read_at).isoformat())
                _require(current["status"] == "registered", "MISSING_BATCH_REGISTRATION")
                _require(digest(current) == saved["receipt_sha256"], "BATCH_REGISTRATION_CHANGED")
        except (KeyError, ValueError, TypeError, sqlite3.Error) as exc:
            gap(row, exc)
        else:
            row["proof"] = proof
    _require(db.in_transaction and digest([scope, schedule]) == expected_sha256, "WINDOW_REVISION")
    return dict(result, covered=sum(1 for _ in reviewable()), window_sha256=expected_sha256, read_at=read_at)


def _comparison_sources(group, records, definitions, weights, rule):
    """Match both originals against the combined plan, including the actual wire scores."""
    from . import evaluation

    singles, permits = [], {}
    baseline = None
    for side in ("first", "second", "combined"):
        row = group[side]
        record = records[row["decision_id"]]
        _require(digest(record) == row["proof"]["record_sha256"], "PERIOD_REVISION")
        proposal = record["proposal"]
        inputs = proposal["inputs"]
        plan = inputs["plan"]
        _require(all(plan[k] == rule[k] for k in ("fusion", "currency", "horizon"))
                 and plan["score_scope"] == rule["universe_rule"], "INCOMPARABLE_RULES")
        common = digest([row["checkpoint"], {k:v for k,v in plan.items() if k not in ("run_id", "factors")},
                         proposal["policy"], proposal["snapshot"], proposal["quotes"],
                         inputs["held_ids"], row["proof"]["versions"]])
        if baseline is None:
            baseline = common
        _require(common == baseline, "DIFFERENT_INPUTS")
        specs = plan["factors"]
        expected = ("first", "second") if side == "combined" else (side,)
        _require(len(specs) == len(expected), "FACTOR_COUNT")
        by_definition = {}
        for spec in specs:
            key = spec["batch_id"]
            batch = record["manifests"][key]["batch"]
            definition = digest(batch["definition"])
            _require(definition not in by_definition, "DUPLICATE_DEFINITION")
            by_definition[definition] = (batch, spec, row["proof"]["scores"][key])
        for label in expected:
            pin = definitions[label]
            _require(pin in by_definition, "FACTOR_DEFINITION")
            batch, spec, proof = by_definition[pin]
            if side == "combined":
                _require(proof == permits[label], "DIFFERENT_FACTOR_SOURCE")
                _require(Decimal(spec["weight"]) == Decimal(weights[label]), "FUSION_WEIGHTS")
            else:
                singles.append(batch)
                permits[label] = proof
    reviews = [evaluation.review_handoff(b, as_of=b["as_of"]) for b in singles]
    reuse = factors.reuse_report(*singles, reviews=reviews, framework_gaps=[])
    _require(reuse["reused"], "UNSCORED_FACTOR")
    return dict(reuse=reuse, sources=permits, targets={k:r["proof"]["target_sha256"] for k,r in group.items()})


def review_factor_comparison(db, *, design, expected_sha256, read_at, read, resolve,
                             resolve_delivery, resolve_comparison):
    """F03-08 → S04-16. Host pins the design and independently grants read access.

    Only compare quant target composition. Costs are a pinned convention, never
    charged or evaluated here. Unapproved or missing dates remain visible.
    """
    sides = ("first", "second", "combined")
    _require(db.in_transaction, "TRANSACTION_REQUIRED")
    changes = db.total_changes
    def authorized():
        grant = resolve_comparison(expected_sha256, read_at)
        _require(digest(design) == expected_sha256 and grant["design_sha256"] == expected_sha256
                 and grant["purpose"] == "target_comparison" and _time(read_at) < _time(grant["read_until"]),
                 "COMPARISON_GRANT")
        return digest(grant)

    grant_pin = authorized()
    contracts._fields(design, ("scope", "schedules", "definitions", "rules", "weights", "approved_common"))
    scope, schedules, rules = design["scope"], design["schedules"], design["rules"]
    definitions, weights = design["definitions"], design["weights"]
    _require(scope["route"] == "quant", "WINDOW_SCOPE")
    contracts._fields(schedules, sides)
    contracts._fields(definitions, sides[:2])
    contracts._fields(weights, sides[:2])
    _require(len(set(definitions.values())) == 2, "DUPLICATE_DEFINITION")
    _require(rules["first"]["weights"] == digest(weights), "FUSION_WEIGHTS")
    approved = design["approved_common"]
    _require(type(approved) is list and len({_time(x) for x in approved}) == len(approved), "DUPLICATE_APPROVAL")
    keys = [r["decision_id"] for lane in schedules.values() for r in lane]
    _require(len(set(keys)) == len(keys), "REUSED_DECISION")
    records, rights = {}, {}

    def load(key):
        records[key] = read(key)
        return records[key]

    def permit(key, when):
        value = resolve(key, when)
        rights.setdefault(key, digest(value))
        _require(rights[key] == digest(value), "SCORE_GRANT_CHANGED")
        return value

    windows = {side:review_scored_window(db, schedule=slots, scope=scope, expected_sha256=digest([scope, slots]),
               read_at=read_at, read=load, resolve=permit, resolve_delivery=resolve_delivery)
               for side, slots in schedules.items()}
    result = targets.compare(windows, rules=rules, approved_common=approved)
    by_date = {side:{_time(r["decision_at"]):r for r in window["periods"]} for side,window in windows.items()}
    kept = []
    for match in result["common"]:
        at = _time(match["at"])
        group = {s:by_date[s][at] for s in sides}
        try:
            proof = _comparison_sources(group, records, definitions, weights, rules["first"])
        except (KeyError, ValueError, TypeError, InvalidOperation) as exc:
            result["excluded"].append(dict(at=match["at"], reason=str(exc) or type(exc).__name__))
        else:
            kept.append(dict(match, proof=proof))

    # A later window can invalidate a previously verified original or grant.
    for window in windows.values():
        for row in window["periods"]:
            if row["status"] == "verified_contract":
                key = row["decision_id"]
                _require(digest(read(key)) == row["proof"]["record_sha256"], "PERIOD_REVISION")
                record = records[key]
                args = ("proposal", record["delivery_id"], row["decision_at"], read_at)
                grant = resolve_delivery(*args)
                _, proof = _read_delivery(db, grant, *args, record["proposal"])
                _require(digest(proof) == row["proof"]["delivery_proof_sha256"], "DELIVERY_CHANGED")
                _require(digest(resolve(key, read_at)) == rights[key], "SCORE_GRANT_CHANGED")
    _require(authorized() == grant_pin and digest(design) == expected_sha256, "COMPARISON_GRANT")
    _require(db.in_transaction and db.total_changes == changes, "COMPARISON_SOURCE_CHANGED")
    return dict(result, common=kept, effect="not_evaluated" if kept else "not_comparable",
                design_sha256=expected_sha256, business_adopted=False, read_at=read_at,
                gaps={s:[r for r in w["periods"] if r["status"] == "gap"] for s,w in windows.items()})


def _label_window(batch, plan, calendar, auction, sessions):
    """Derive the first permitted auction before looking at any price."""
    from zoneinfo import ZoneInfo
    from domains.data_support.universe import market_session
    from . import labels

    signal = _time(batch["as_of"])
    _require(calendar["market"] == "XNAS" and calendar["timezone"] == "America/New_York"
             and auction in ("open", "close") and type(sessions) is int and sessions > 0
             and sessions < len(calendar["sessions"]), "LABEL_CALENDAR")
    ranking._visible(calendar, signal)
    if plan["horizon"].endswith("d") and plan["horizon"][:-1].isdigit():
        _require(sessions == int(plan["horizon"][:-1]), "LABEL_HORIZON")
    entry, exit_at = labels._interval(batch, plan)
    earliest = signal + timedelta(seconds=plan["delay_seconds"])
    day = signal.astimezone(ZoneInfo(calendar["timezone"])).date().isoformat()

    def lookup(day, later):
        receipt = market_session([calendar], "XNAS", day, as_of=batch["as_of"],
                                 next_session=later, replay=True)
        _require(receipt["status"] != "unknown", "LABEL_CALENDAR_GAP")
        return receipt["session"]

    current = lookup(day, False)
    while not current or _time(current[auction]) <= signal or _time(current[auction]) < earliest:
        current = lookup(day, True)
        day = current["date"]
    _require(_time(entry) == _time(current[auction]), "LABEL_FIRST_AUCTION")
    for _ in range(sessions):
        current = lookup(current["date"], True)
    _require(_time(exit_at) == _time(current[auction]), "LABEL_EXIT_AUCTION")
    return entry, exit_at


def _label_quote(source, value, sid, stamp, auction, known):
    if source is None:
        _require(value is None, "LABEL_MISSING_QUOTE")
        return
    contracts._fields(source, "security_id observed_at available_at event_id field unit value currency adjustment".split())
    _text(source["event_id"])
    _require(source["security_id"] == sid and _time(source["observed_at"]) == _time(stamp)
             and _time(stamp) <= _time(source["available_at"]) <= known
             and source["currency"] == "USD" and source["adjustment"] == "raw"
             and source["unit"] == "USD_per_unadjusted_share", "LABEL_QUOTE_SCOPE")
    if auction == "close":
        price = point_in_time.price_semantics(dict(source, actions=[]))
        _require(price["usable"] and price["field"] == "closeunadj" and price["adjustment"] == "raw",
                 "LABEL_CLOSE_BASIS")
    else:
        _require(source["field"] == "official_opening_auction", "LABEL_OPEN_BASIS")
    _require(value is not None and point_in_time._number(value) == point_in_time._number(source["value"]) > 0,
             "LABEL_PRICE_MISMATCH")


def review_return_labels(batch, plan, valuations, *, as_of, resolve):
    """Read-only F03-04 review. Host resolves separate frozen schedule and original rights.

    The host attests the horizon in trading sessions, the calendar available at signal
    time and each original revision. A label gap cannot suppress a contemporaneous score.
    No entry in the target or trading path may use the resulting ex-post labels.
    """
    from . import evaluation, labels

    def read():
        grant = resolve(batch["batch_id"], as_of)
        contracts._fields(grant, ("purpose valid_from valid_until revoked batch_sha256 plan_sha256 "
                                  "calendar calendar_sha256 auction sessions records_sha256 originals "
                                  "originals_sha256 data_version policy_id").split())
        _require(grant["purpose"] == "RETURN_LABELS" and grant["revoked"] is False
                 and _time(grant["valid_from"]) <= _time(as_of) < _time(grant["valid_until"]),
                 "LABEL_RIGHTS")
        _require(grant["batch_sha256"] == batch["sha256"] and grant["plan_sha256"] == digest(plan)
                 and grant["policy_id"] == plan["policy_id"] and grant["records_sha256"] == digest(valuations)
                 and grant["calendar_sha256"] == digest(grant["calendar"])
                 and grant["originals_sha256"] == digest(grant["originals"]), "LABEL_REVISION")
        factors.read_scores(batch, at=batch["as_of"], expected_sha256=grant["batch_sha256"])
        return grant

    try:
        grant = read()
        pin = digest(grant)
        entry, exit_at = _label_window(batch, plan, grant["calendar"], grant["auction"], grant["sessions"])
        chosen, _, _ = factors._snapshot(valuations, batch["members"], as_of, batch["replay"],
                                         data_version=_text(grant["data_version"]))
        if _time(exit_at) <= _time(as_of):
            for sid, record in chosen.items():
                data = record["data"]
                source = grant["originals"][record["evidence_ref"]]
                contracts._fields(source, ("security_id revision data_version entry exit events "
                                           "events_complete available_at").split())
                _require(source["security_id"] == sid and type(source["revision"]) is int
                         and source["revision"] == record["revision"]
                         and source["data_version"] == grant["data_version"]
                         and _time(exit_at) <= _time(source["available_at"]) <= _time(record["available_at"])
                         and digest(source["events"]) == digest(data["events"])
                         and source["events_complete"] is data["events_complete"], "LABEL_ORIGINAL")
                if source["entry"] is not None and source["exit"] is not None:
                    _require(source["entry"]["event_id"] != source["exit"]["event_id"], "LABEL_QUOTE_REUSE")
                for leg, stamp in (("entry", entry), ("exit", exit_at)):
                    _label_quote(source[leg], data[leg+"_price"], sid, stamp, grant["auction"],
                                 _time(source["available_at"]))
        result = labels.build_labels(batch, plan, valuations, as_of=as_of)
        report = evaluation.review_handoff(batch, as_of=as_of, labels=result)
        _require(pin == digest(read()), "LABEL_AUTHORITY_CHANGED")
        return dict(labels=result, review=report, authority_sha256=pin, execution_eligible=False)
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("LABEL_SOURCE_INCOMPLETE") from exc
