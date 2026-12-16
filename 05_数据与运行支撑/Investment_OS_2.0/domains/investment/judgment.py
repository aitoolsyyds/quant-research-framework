"""Research decisions and append-only history. No trading, model or scheduler I/O.

The host supplies an independent source resolver, verified policy and quote/rule
records at each call, and owns SQLite transactions. Times require an offset.
"""
from copy import deepcopy
from decimal import Decimal, Context, localcontext
import json
import re

from domains.control.contracts import digest
from domains.control.tasks import _stamp


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _text(x):
    return type(x) is str and bool(x.strip()) and x == x.strip() and x.isprintable()


def _money(x):
    return type(x) is str and re.fullmatch(r"(?:0|[1-9]\d{0,15})\.\d{2}", x, re.ASCII) and Decimal(x) > 0


def _amount(x):
    return type(x) is str and bool(re.fullmatch(r"-?(?:0|[1-9]\d{0,15})\.\d{2}", x, re.ASCII))


def _subtract(a, b):
    with localcontext(Context(prec=40)):
        return str(Decimal(a) - Decimal(b))


def _readable(record, instant, clock="available_at"):
    """A supplied receipt or processing time can delay availability, never advance it."""
    if not record.get(clock) or _stamp(record[clock]) > instant:
        return False
    return all(record[k] and _stamp(record[k]) <= instant
               for k in ("available_at", "published_at", "received_at", "ingested_at", "processed_at",
                         "first_readable_at", "first_visible_at") if k != clock and k in record)


def _on(record, instant, clock="available_at"):
    return (_readable(record, instant, clock) and bool(record.get("valid_until"))
            and instant < _stamp(record["valid_until"]))


def reasoning(claim, *, resolve, at):
    """Check both sides against the cited immutable excerpts, not AI confidence."""
    cutoff = _stamp(at)
    missing, cited, facts, alternatives = [], {}, [], []
    seen, origins, sources = set(), set(), {}
    for side in ("support", "against"):
        cited[side] = []
        for ref in claim.get(side) or []:
            if not isinstance(ref, dict) or not _text(ref.get("id")):
                missing.append("invalid_reference:" + side)
                continue
            identifier = ref["id"]
            if identifier in seen:
                missing.append("duplicate:" + identifier)
                continue
            seen.add(identifier)
            obj = resolve(identifier)
            if (not obj or obj.get("id") != identifier or not _text(obj.get("locator"))
                    or obj.get("instrument_id") != claim["instrument_id"]
                    or obj.get("kind") not in {"fact", "forecast", "hypothesis"}
                    or not _text(obj.get("excerpt")) or not _text(obj.get("source_version"))
                    or obj.get("verified") is not True or digest(obj) != ref.get("sha256")
                    or not _readable(obj, cutoff)):
                missing.append("evidence:" + identifier)
                continue
            origin = (obj["source_version"], obj["locator"])
            if origin in origins:
                missing.append("duplicate:" + identifier)
                continue
            origins.add(origin)
            if "amount" in ref and (not _amount(ref["amount"]) or
                    (ref["amount"], ref.get("unit"), ref.get("currency")) !=
                    (obj.get("amount"), obj.get("unit"), obj.get("currency"))
                    or not _text(obj.get("unit")) or not _text(obj.get("currency"))):
                missing.append("number:" + identifier)
                continue
            cited[side].append(identifier)
            sources[identifier] = (ref, obj)
            entry = dict(id=identifier, side=side, kind=obj["kind"], source_version=obj["source_version"],
                         locator=obj["locator"], sha256=ref["sha256"], available_at=obj["available_at"])
            if obj["kind"] == "fact":
                facts.append(entry)
            else:
                alternatives.append(entry)
        if not cited[side]:
            missing.append("one_sided:" + side)
    if not any(x["side"] == "support" for x in facts):
        missing.append("no_supporting_fact")
    explanations = claim.get("alternatives", [])
    if type(explanations) is not list or not explanations or not all(map(_text, explanations)):
        missing.append("alternative_explanation")
    if not _text(claim.get("invalidation_rule")):
        missing.append("invalidation_rule")
    adjustment = claim.get("profit_bridge")
    operating_change = None
    if adjustment is not None:
        # All amounts are changes for the same scope and period, bound to the cited figures.
        if (set(adjustment) != {"reported", "one_off"} or len(set(adjustment.values())) != 2 or
                not set(adjustment.values()) <= {f["id"] for f in facts}):
            missing.append("unverified_profit_bridge")
        else:
            a, left = sources[adjustment["reported"]]
            b, right = sources[adjustment["one_off"]]
            if (not _amount(a.get("amount")) or not _amount(b.get("amount"))
                    or (left.get("field"), right.get("field")) != ("profit", "gain")
                    or not all(_text(left.get(k)) and left[k] == right.get(k) for k in ("period","scope"))
                    or a["unit"] != b["unit"]
                    or a["currency"] != b["currency"]):
                missing.append("incomparable_profit_bridge")
            else:
                operating_change = _subtract(a["amount"], b["amount"])
                if Decimal(operating_change) <= 0:
                    missing.append("no_recurring_growth")
    return dict(**cited, facts=facts, inferences=alternatives, alternatives=deepcopy(explanations),
                invalidation_rule=claim.get("invalidation_rule"), recurring_change=operating_change, gaps=missing)


def study(hypothesis, *, at, argument=None):
    """Keep the observation schedule separate from the evidence required for handoff."""
    required = ("id", "version", "statement", "measure", "target", "data_ref",
                "falsifier", "reviewer", "start", "end", "review_at")
    if not isinstance(hypothesis, dict):
        return {"status": "untestable", "missing": list(required)}
    gaps = [k for k in required if not _text(hypothesis.get(k))]
    if gaps:
        return {"status":"untestable", "missing":gaps}
    start, end, review = map(_stamp, (hypothesis["start"], hypothesis["end"], hypothesis["review_at"]))
    _require(start < end <= review, "invalid study window")
    time = _stamp(at)
    state = "pending" if time < start else "observe" if time < end else "due"
    result = dict(status=state, plan=deepcopy(hypothesis), plan_sha256=digest(hypothesis), missing=[])
    if argument is not None:
        result.update(evidence_sha256=digest(argument), evidence_gaps=list(argument["gaps"]))
    return result


def trend(records, *, instrument, at, sessions, rule_version, closes):
    """Describe changes over exact sessions from a licensed, versioned price series."""
    time = _stamp(at)
    _require(_text(rule_version) and _text(instrument) and type(sessions) is list
             and len(sessions) >= 2 and sorted(set(sessions)) == sessions, "invalid window")
    from datetime import date, datetime
    from zoneinfo import ZoneInfo
    day = datetime.fromisoformat(time).astimezone(ZoneInfo("America/New_York")).date()
    _require(all(date.fromisoformat(k).isoformat() == k and date.fromisoformat(k) <= day
                 for k in sessions), "future or malformed date")
    rows, gaps = {}, []
    for row in records:
        if row["instrument_id"] != instrument or row["session"] not in sessions or not _readable(row, time):
            continue
        k = row["session"]
        close = closes.get(k)
        if (not close or not row.get("observed_at") or
                datetime.fromisoformat(_stamp(close)).astimezone(ZoneInfo("America/New_York")).date().isoformat() != k
                or not _stamp(close) <= _stamp(row["observed_at"]) <= _stamp(row["available_at"])):
            gaps.append("clock:" + k)
        if k in rows:
            gaps.append("duplicate:" + k)
        if (row.get("suspended") is not False or row.get("basis") != "split"
                or row.get("currency") != "USD" or row.get("verified") is not True
                or not _money(row.get("close")) or not _text(row.get("source_ref"))):
            gaps.append("unusable:" + k)
        rows[k] = row
    gaps.extend("missing:" + k for k in sessions if k not in rows)
    result = dict(instrument_id=instrument, sessions=list(sessions), as_of=time, rule=rule_version,
                  snapshot=digest(rows), limitations=sorted(gaps), change=None)
    if not gaps:
        result["change"] = _subtract(rows[sessions[-1]]["close"], rows[sessions[0]]["close"])
    return result


def review(request, *, resolve, policy, terms):
    """Resolve the decision as of formation. Research-only, never an order or an allocation.

    terms are independently reviewed price, valuation and risk observations, NOT a
    decision in the incoming model text. The cap is the tighter of the two bounds.
    """
    path, symbol = request["path"], request["instrument_id"]
    _require(path in ("value","short_term") and _text(symbol), "invalid path or instrument")
    for key in ("judgment_id", "strategy_id", "account_id", "policy_version", "rule_version", "reason"):
        _require(_text(request[key]), key)
    formed, expiry = _stamp(request["decision_at"]), _stamp(request["valid_until"])
    _require(formed < expiry, "expired on formation")
    claim = request["claim"]
    _require(claim["instrument_id"] == symbol and _text(claim.get("statement")), "claim mismatch")
    argument = reasoning(claim, resolve=resolve, at=formed)
    plan = study(request.get("hypothesis"), at=formed, argument=argument)
    gaps = list(argument["gaps"])
    if plan["missing"] or plan["status"] == "pending":
        gaps.append("hypothesis")
    scope = ("account_id", "strategy_id", "policy_version", "path")
    if (not policy or policy.get("status") != "effective" or policy.get("currency") != "USD"
            or policy.get("instrument_id", symbol) != symbol
            or not all(policy.get(k) == request[k] for k in scope)
            or policy.get("mode") != "actual_planning" or not _text(policy.get("portfolio_id"))
            or not re.fullmatch("[0-9a-f]{64}", request["policy_version"])
            or not policy.get("first_visible_at") or not _on(policy, formed, "effective_at")
            or expiry > _stamp(policy["valid_until"])
            or not _text(policy.get("confirmation_ref"))):
        gaps.append("effective_policy")
    if (not terms or not all(terms.get(k) == request[k] for k in (*scope, "instrument_id","rule_version"))
            or not policy or terms.get("mode") != "actual_planning"
            or terms.get("portfolio_id") != policy.get("portfolio_id")
            or not re.fullmatch("[0-9a-f]{64}", terms.get("risk_snapshot") or "")
            or terms.get("currency") != "USD" or terms.get("basis") != "raw"
            or not _text(terms.get("source_ref")) or not _text(terms.get("valuation_ref"))
            or not _on(terms, formed) or not all(_money(terms.get(k)) for k in ("quote","valuation_cap","risk_cap"))
            or type(terms.get("risk_allowed")) is not bool or type(terms.get("trigger_met")) is not bool
            or type(terms.get("invalidated")) is not bool):
        gaps.append("valuation_or_risk")
    cap, outcome = None, None
    if path == "short_term" and not gaps and plan["status"] == "due":
        ref = terms.get("outcome_ref")
        observed = resolve(ref) if _text(ref) else None
        if (observed and observed.get("verified") is True and observed.get("id") == ref
                and observed.get("instrument_id") == symbol and _text(observed.get("source_version"))
                and observed.get("plan_sha256") == plan["plan_sha256"]
                and observed.get("conclusion") in ("supports", "refutes")
                and _readable(observed, formed)
                and _stamp(plan["plan"]["end"]) <= _stamp(observed["available_at"])):
            outcome = dict(id=ref, sha256=digest(observed), conclusion=observed["conclusion"])
    if gaps:
        verdict = "insufficient_evidence"
    else:
        cap = min(terms["valuation_cap"], terms["risk_cap"], key=Decimal)
        if terms["invalidated"] or not terms["risk_allowed"] or (outcome and outcome["conclusion"] == "refutes"):
            verdict = "abandon"
        elif (not terms["trigger_met"] or Decimal(terms["quote"]) > Decimal(cap)
              or (path == "short_term" and not outcome)):
            verdict = "watch"
        else:
            verdict = "candidate"
            expiry = min(expiry, _stamp(terms['valid_until']))
    return dict(judgment_id=request["judgment_id"], instrument_id=symbol, path=path, strategy_id=request["strategy_id"],
                account_id=request["account_id"], policy_version=request["policy_version"], rule_version=request["rule_version"],
                decision=verdict, reason=request["reason"], decision_at=formed, valid_until=expiry,
                buy_price_cap=cap, currency="USD", invalidation_rule=argument["invalidation_rule"],
                evidence_ids=argument["support"], counter_evidence=argument["against"], hypothesis=plan,
                review=argument, outcome=outcome, gaps=gaps, request_digest=digest(request), policy_digest=digest(policy),
                terms_digest=digest(terms), execution_eligible=False)

def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS inv_judgment_log (
        id TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, sha TEXT NOT NULL,
        PRIMARY KEY(id,version))""")
    db.execute("""CREATE TABLE IF NOT EXISTS inv_judgment_watch (
        id TEXT NOT NULL, at TEXT NOT NULL, body TEXT NOT NULL, sha TEXT NOT NULL, PRIMARY KEY(id,at))""")


def history(db, identifier, *, at):
    return _versions(db, identifier, visible_by=_stamp(at))


def _versions(db, identifier, *, visible_by=None, received_by=None):
    rows = []
    head = None
    for version, raw, sha in db.execute("SELECT version,body,sha FROM inv_judgment_log WHERE id=? ORDER BY version",
                                        (identifier,)):
        obj = json.loads(raw)
        _require(obj["version"] == version == len(rows) + 1 and obj["judgment_id"] == identifier
                 and digest(obj) == sha and obj["previous"] == head, "broken judgment history")
        if ((visible_by and obj["visible_at"] > visible_by)
                or (received_by and obj["received_at"] > received_by)):
            break
        rows.append(obj)
        head = sha
    return rows


def _watch_at(db, item, instant):
    """Only a fresh decision can resolve a trigger, including one during delivery."""
    identifier = item["judgment_id"]
    formed = item["card"]["decision_at"]
    latest = None
    for clock, raw, sha in db.execute(
            "SELECT at,body,sha FROM inv_judgment_watch WHERE id=? AND at<=? ORDER BY at DESC",
            (identifier, instant)):
        row = json.loads(raw)
        _require(digest(row) == sha and clock == row["at"] and row["judgment_id"] == identifier, "monitor drift")
        if latest is None:
            latest = row
        if clock < formed:
            break
        if row["triggers"] and (row["version"] == item["version"] or clock > formed):
            return latest, clock
    return latest, None


def _record(db, card, *, version, published_at, effective_at, received_at):
    _require(db.in_transaction and type(version) is int and version > 0, "transaction or version")
    published, effective, received = map(_stamp, (published_at, effective_at, received_at))
    _require(card["decision_at"] <= min(published, effective) and published <= received,
             "inconsistent visibility clocks")
    instant = max(received, effective)
    key = card["judgment_id"]
    prior = _versions(db, key)
    _require(version <= len(prior)+1, "missing previous version")
    old = prior[version-2] if version > 1 else None
    if old:
        if card.get("withdrawn"):
            # Never expose a scheduled card through an earlier cancellation.
            instant = max(instant, old["visible_at"])
        _require(all(card[k] == old["card"][k] for k in ("account_id","instrument_id","strategy_id","path"))
                 and old["visible_at"] <= instant and old["received_at"] <= received, "revision scope or clock")
    if card["decision"] == "candidate":
        _require(instant < card["valid_until"], "not available in time")
        if old and version > len(prior):
            _, trigger = _watch_at(db, old, instant)
            _require(card["decision_at"] >= old["visible_at"] and
                     (not trigger or card["decision_at"] >= trigger), "stale reassessment")
    item = dict(judgment_id=key, version=version, published_at=published, received_at=received,
                effective_at=effective, visible_at=instant, card=card, previous=digest(old) if old else None)
    if old:
        item["supersedes"] = dict(judgment_id=key, version=version-1, visible_at=instant,
                                  effective_at=effective, prior_digest=digest(old))
    if version <= len(prior):
        _require(item == prior[version-1], "judgment version conflict")
    else:
        db.execute("INSERT INTO inv_judgment_log VALUES(?,?,?,?)",
                   (key, version, json.dumps(item, sort_keys=True, allow_nan=False), digest(item)))
    return item


def publish(db, request, *, resolve, policy, terms, version, published_at, received_at, effective_at):
    card = review(request, resolve=resolve, policy=policy, terms=terms)
    return _record(db, card, version=version, published_at=published_at, received_at=received_at,
                   effective_at=effective_at)


def withdraw(db, identifier, *, previous_version, reason, published_at, received_at, effective_at):
    _require(_text(reason) and type(previous_version) is int and previous_version > 0, "withdrawal reason or version")
    rows = _versions(db, identifier, received_by=_stamp(received_at))
    _require(len(rows) >= previous_version, "unknown judgment version")
    before = rows[previous_version - 1]
    _require(not before["card"].get("withdrawn"), "already withdrawn")
    _require(before["published_at"] <= _stamp(published_at), "withdrawal before original")
    card = dict(before["card"], decision="abandon", reason=reason, decision_at=_stamp(published_at),
                buy_price_cap=None, withdrawn=True)
    return _record(db, card, version=previous_version+1, received_at=received_at,
                   published_at=published_at, effective_at=effective_at)


def current(db, identifier, *, at):
    rows = history(db, identifier, at=at)
    if not rows:
        return None
    latest = rows[-1]
    card = latest["card"]
    state = ("withdrawn" if card.get("withdrawn") else
             "expired" if _stamp(at) >= card["valid_until"] else card["decision"])
    return dict(latest, state=state)


def monitor(db, identifier, *, at, online, triggers):
    _require(db.in_transaction and type(online) is bool and type(triggers) is list
             and all(map(_text, triggers)), "invalid observation")
    instant = _stamp(at)
    original = current(db, identifier, at=at)
    _require(original is not None, "judgment not visible")
    prior, pending = _watch_at(db, original, instant)
    if prior and prior["at"] == instant:
        _require(prior["online"] == online and prior["triggers"] == triggers and
                 prior["version"] == original["version"], "observation conflict")
        return prior
    _require(not db.execute("SELECT 1 FROM inv_judgment_watch WHERE id=? AND at>? LIMIT 1",
                            (identifier, instant)).fetchone(), "stale observation")
    card = original["card"]
    state = original["state"]
    if not online:
        state = "interrupted"
    elif (triggers or pending) and state in ("watch","candidate","insufficient_evidence"):
        state = "reassess"
    now = dict(judgment_id=identifier, version=original["version"], instrument_id=card["instrument_id"],
               at=instant, online=online, triggers=list(triggers), status=state, reason=card["reason"],
               last_success=instant if online else prior["last_success"] if prior else None)
    db.execute("INSERT INTO inv_judgment_watch VALUES(?,?,?,?)", (identifier,instant,json.dumps(now),digest(now)))
    return now


def impact(db, identifier, *, at, links):
    """Return notices for downstream review, never cancel an order or alter positions."""
    rows = history(db, identifier, at=at)
    notices = []
    for link in links:
        if link["judgment_id"] != identifier:
            continue
        rev = link["version"]
        _require(type(rev) is int and 1 <= rev <= len(rows), "unknown link")
        if rev == len(rows) and current(db, identifier, at=at)["state"] == "candidate":
            continue
        prior = rows[rev-1]
        _require(prior["card"]["decision"] == "candidate" and _text(link["id"]), "invalid dependency")
        notices.append(dict(id=link["id"], judgment_id=identifier, version=rev,
                            action={"target":"invalidate", "pending":"check_cancellation",
                                    "filled":"retain_and_reassess"}[link["type"]],
                            superseded_by=rows[rev].get("supersedes") if rev < len(rows) else None))
    return notices


def handoff(db, identifier, *, at, resolve, policy, combined=False, score_ref=None, verify_score=None):
    """Produce a research reference for 02. Never generate a trading target."""
    item = current(db, identifier, at=at)
    _require(type(combined) is bool, "invalid use")
    if not item or item["state"] != "candidate":
        return dict(eligible=False, reason=item["state"] if item else "not_visible")
    card = item["card"]
    if not policy or digest(policy) != card["policy_digest"]:
        return dict(eligible=False, reason="policy_changed")
    hypothesis = card["hypothesis"]
    expected = study(hypothesis.get("plan"), at=card["decision_at"], argument=card["review"])
    if (hypothesis != expected or expected["status"] not in ("observe", "due")
            or expected["evidence_gaps"]):
        return dict(eligible=False, reason="hypothesis_changed")
    for ref in card["review"]["facts"] + card["review"]["inferences"]:
        source = resolve(ref["id"])
        if not source or digest(source) != ref["sha256"]:
            return dict(eligible=False, reason="evidence_missing")
    if card["outcome"] and digest(resolve(card["outcome"]["id"])) != card["outcome"]["sha256"]:
        return dict(eligible=False, reason="outcome_changed")
    _, pending = _watch_at(db, item, _stamp(at))
    if pending:
        return dict(eligible=False, reason="reassess")
    stored = digest({k:v for k,v in item.items() if k != "state"})
    if combined:
        score = verify_score(score_ref) if _text(score_ref) and verify_score else None
        if (not score or score.get("missing_reason") is not None
                or not _text(score.get("score"))
                or not re.fullmatch(r"-?(?:0|[1-9][0-9]*)\.[0-9]{6}", score["score"])):
            return dict(eligible=False, reason="score_missing")
        if (score.get("verified") is not True or score.get("ref") != score_ref or not _text(score.get("source_version"))
                or score.get("judgment_digest") != stored or score.get("instrument_id") != card["instrument_id"]
                or score.get("strategy_id") != card["strategy_id"]
                or not _on(score, _stamp(at), "signal_available_at")):
            return dict(eligible=False, reason="score_incompatible")
    return dict(eligible=True, judgment_id=identifier, version=item["version"],
                visible_at=item["visible_at"], card=card, sha256=stored, receiver="02",
                score_ref=score_ref if combined else None, score_digest=digest(score) if combined else None,
                score_version=score["source_version"] if combined else None, execution_eligible=False)
