"""Offline investment policy register. Caller owns SQLite transactions and clock.

Versions are immutable within each (kind, key) stream. The portfolio key is
the scope of a policy stream. Its revision includes drafts and decisions.
Configure the human-source resolver in trusted application code, never from
request fields. A policy is a planning record, not permission to trade.
"""
import hashlib
import json
import re
import sqlite3
from contextlib import contextmanager
from decimal import Decimal

from domains.control import authority, contracts
from domains.control.tasks import _stamp


MODES = ("trial", "paper_simulation", "actual_planning")
PATHS = ("value", "short_term")
CURRENCIES = ("USD", "AUD", "CNY", "HKD", "EUR", "GBP", "JPY", "CAD", "CHF", "SGD", "NZD")
LIMITS = ("max_order_qty", "max_positions", "max_position_pct", "max_gross_exposure_pct",
          "max_drawdown_pct", "limit_action", "drawdown_action")


def install(db: sqlite3.Connection):
    authority.install(db)
    contracts.install(db)
    db.execute("""CREATE TABLE IF NOT EXISTS main.inv_policy_record (
        kind TEXT NOT NULL, key TEXT NOT NULL, revision INTEGER NOT NULL,
        recorded_at TEXT NOT NULL, body TEXT NOT NULL, digest TEXT NOT NULL,
        decision_ref TEXT UNIQUE, PRIMARY KEY(kind,key,revision))""")


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("nonempty text required")
    return value


def _id(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", _text(value)):
        raise ValueError("expected opaque identifier or alias")
    return value


def _texts(items):
    if type(items) not in (tuple, list):
        raise ValueError("expected a list")
    return [_text(item) for item in items]


def _version(n):
    if type(n) is not int or n < 1:
        raise ValueError("positive version required")
    return n


def _number(value, *, positive=False, percent=False):
    if not re.fullmatch(r"[0-9]{1,14}(?:\.[0-9]{1,6})?", _text(value)):
        raise ValueError("expected nonnegative fixed-point string")
    number = Decimal(value)
    if positive and not number or percent and number > 100:
        raise ValueError("number outside range")
    return value


def _append(db, kind, key, revision, data, recorded_at, *, decision_ref=None):
    revision = _version(revision)
    at = _stamp(recorded_at)
    record = dict(data, kind=kind, key=key, revision=revision, recorded_at=recorded_at)
    body = _json(record)
    digest = hashlib.sha256(body.encode()).hexdigest()
    # The composite primary key arbitrates competing writers. A retry with an
    # identical version returns its original receipt.
    prior = db.execute("""SELECT revision,recorded_at,body FROM main.inv_policy_record
        WHERE kind=? AND key=? AND revision<=? ORDER BY revision DESC LIMIT 1""",
                       (kind, key, revision)).fetchone()
    if prior and prior[0] == revision:
        if prior[2] != body:
            raise ValueError("conflicting version")
    else:
        if revision != (prior[0] + 1 if prior else 1) or prior and prior[1] > at:
            raise ValueError("missing predecessor or clock regression")
        db.execute("INSERT INTO main.inv_policy_record VALUES (?,?,?,?,?,?,?)",
                   (kind, key, revision, at, body, digest, decision_ref))
    return dict(record, sha256=digest)


def _decode(row):
    body, digest = row
    if hashlib.sha256(body.encode()).hexdigest() != digest:
        raise ValueError("record digest mismatch")
    return dict(json.loads(body), sha256=digest)


def _get(db, kind, key, revision=1):
    row = db.execute("""SELECT body,digest FROM main.inv_policy_record
        WHERE kind=? AND key=? AND revision=?""", (kind, key, _version(revision))).fetchone()
    if row is None:
        raise ValueError("unknown record or version")
    return _decode(row)


def _history(db, kind, key, at):
    return [_decode(row) for row in db.execute("""SELECT body,digest FROM main.inv_policy_record
        WHERE kind=? AND key=? AND recorded_at<=? ORDER BY revision""", (kind, key, _stamp(at)))]


@contextmanager
def _registration(db):
    # Preserve the caller's commit/rollback boundary even when this is its
    # first write. A failed post-write check must undo local trigger effects.
    if not db.in_transaction:
        db.execute("BEGIN")
    db.execute("SAVEPOINT investment_registration")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK TO investment_registration")
        raise
    finally:
        db.execute("RELEASE investment_registration")


def _records(db, table):
    # A private cursor avoids changing the host's row factory. Do not let a
    # temporary table shadow the control register on the same connection.
    if (db.execute("SELECT 1 FROM temp.sqlite_master WHERE name=? COLLATE NOCASE", (table,)).fetchone()
            or not db.execute("SELECT 1 FROM main.sqlite_master WHERE name=? AND type='table'", (table,)).fetchone()):
        raise ValueError("missing or shadowed control register")
    cur = db.cursor()
    cur.row_factory = sqlite3.Row
    return cur


def _source_proof(db, doc, ref, key, original, scenario, at):
    """Require both original verification and the matching 05 to 01 inbox entry."""
    fields = {"owner", "original", "scenario", "source_ref", "principle_id", "version",
              "available_at", "transfer_id", "receipt_id"}
    if type(doc) is not dict or doc.keys() != fields:
        return None
    if (doc["source_ref"] != ref or doc["principle_id"] != key or doc["original"] != original
            or doc["scenario"] != scenario):
        return None
    if any(type(value) is not str or not value.strip() for value in doc.values()):
        return None
    return _snapshot_proof(db, doc, ref, "principle/" + key, "investment.principle.v1", at)


def _snapshot_proof(db, doc, ref, snapshot_id, rule_version, at):
    """Match an original to one sealed 05 to 01 transfer and its timed receipt."""
    transfer = doc["transfer_id"]
    cur = _records(db, "control_contracts")
    records = contracts.handle(cur, "history", {"transfer_id": transfer}, now=at)
    sent = records["sent"]
    inbox = [r for r in records["receipts"] if r["receipt_id"] == doc["receipt_id"]]
    if not sent or len(inbox) != 1 or inbox[0]["status"] != "received":
        return None
    receipt, packet = inbox[0], sent["packet"]
    document = {k: v for k, v in doc.items() if k not in ("transfer_id", "receipt_id")}
    data = dict(snapshot_id=snapshot_id, rule_version=rule_version,
                available_at=doc["available_at"], records_digest=contracts.digest(document))
    expected = dict(transfer_id=transfer, source_ref=ref, schema_version=contracts.VERSION,
                    sender="05", receiver="01", object_type="DataSnapshot", data=data,
                    run_id=_text(packet["run_id"]), as_of=packet["as_of"])
    pin = contracts.digest(expected)
    if (packet != dict(expected, digest=pin) or sent["status"] != "sent"
            or receipt["expected_digest"] != pin or receipt["digest"] != pin
            or receipt["observed_sha256"] != contracts.digest(packet)
            or receipt["transfer_id"] != transfer or receipt["receiver"] != "01"
            or not (_stamp(doc["available_at"]) <= _stamp(packet["as_of"]) <= _stamp(sent["recorded_at"])
                    <= _stamp(receipt["recorded_at"]) <= _stamp(at))):
        return None
    return dict(receipt_id=doc["receipt_id"], document=doc, binding=contracts.digest([sent, receipt]))


def _has_sources(db, item, owner):
    proofs = item.get("proofs", [])
    if (item["questions"] or not proofs or len(proofs) != len(item["sources"])
            or len(set(item["sources"])) != len(proofs)):
        return False
    for ref, proof in zip(item["sources"], proofs):
        doc = proof["document"]
        if (doc["owner"] != owner or proof != _source_proof(
                db, doc, ref, item["key"], item["original"], item["scenario"], item["recorded_at"])):
            return False
    return True


def save_principle(db, principle_id, revision, *, original, interpretation, sources, scenario,
                   recorded_at, questions=(), verifier=None):
    """Verifier is a trusted original-source lookup, never supplied by a request."""
    sources, questions = _texts(sources), _texts(questions)
    if interpretation is not None:
        _text(interpretation)
    proofs = []
    if not sources:
        questions.append("missing source")
    elif len(set(sources)) != len(sources):
        questions.append("duplicated source")
    else:
        for ref in sources:
            doc = verifier(ref) if callable(verifier) else None
            proof = _source_proof(db, doc, ref, principle_id, original, scenario, recorded_at)
            if not proof:
                questions.append("unverified source: " + ref)
            else:
                proofs.append(proof)
    if not interpretation:
        questions.append("missing interpretation")
    with _registration(db):
        item = _append(db, "principle", _id(principle_id), revision, {
            "original": _text(original), "interpretation": interpretation, "sources": sources,
            "proofs": proofs, "scenario": _text(scenario), "questions": questions,
            "status": "pending_explanation" if questions else "interpreted"}, recorded_at)
        if not questions and not _has_sources(db, item, proofs[0]["document"]["owner"]):
            raise ValueError("principle evidence changed during registration")
        return item


def principle_diff(db, principle_id, before, after):
    left, right = (_get(db, "principle", _id(principle_id), v) for v in (before, after))
    return {k: (left[k], right[k]) for k in
            ("original", "interpretation", "sources", "scenario", "questions", "status")
            if left[k] != right[k]}


def principle_at(db, principle_id, as_of):
    rows = _history(db, "principle", _id(principle_id), as_of)
    return rows[-1] if rows else None


def register_portfolio(db, portfolio_id, *, display_name, purpose, owner, strategy_id,
                       mode, account_alias=None, capacity_ref=None, recorded_at):
    if mode not in MODES:
        raise ValueError("unknown planning mode")
    if capacity_ref is not None:
        _id(capacity_ref)
        if account_alias is None:
            raise ValueError("account capacity requires account binding")
    return _append(db, "portfolio", _id(portfolio_id), 1, {
        "display_name": _text(display_name), "purpose": _text(purpose), "owner": _id(owner),
        "strategy_id": _id(strategy_id), "mode": mode, "capacity_ref": capacity_ref,
        "account_alias": _id(account_alias) if account_alias is not None else None}, recorded_at)


def portfolio_at(db, portfolio_id, as_of):
    records = _history(db, "portfolio", _id(portfolio_id), as_of)
    return records[0] if records else None


def account_members(db, *, owner, account_alias, capacity_ref, mode, as_of,
                    security_id=None, path=None, portfolio_id=None):
    """Identify portfolios first. Narrow to one opportunity only when explicitly requested."""
    if security_id is not None or path is not None:
        _id(security_id)
        if path not in PATHS:
            raise ValueError("expected opportunity path")
    if mode not in MODES:
        raise ValueError("unknown planning mode")
    rows = db.execute("""SELECT body,digest FROM main.inv_policy_record WHERE kind='portfolio'
        AND recorded_at<=? AND json_extract(body,'$.owner')=? AND json_extract(body,'$.account_alias')=?
        AND json_extract(body,'$.capacity_ref')=? AND json_extract(body,'$.mode')=? ORDER BY key""",
                      (_stamp(as_of), _id(owner), _id(account_alias), _id(capacity_ref), mode))
    members = [_decode(row) for row in rows]
    if portfolio_id is not None:
        identity = _id(portfolio_id)
        members = [m for m in members if m["key"] == identity]
    if security_id is None:
        return members
    return [dict(member, goal=goal) for member in members
            for goal in goals_at(db, member["key"], security_id, as_of, path=path)]


def _visible_ref(db, kind, key, version, at):
    row = _get(db, kind, key, version)
    if _stamp(row["recorded_at"]) > _stamp(at):
        raise ValueError("reference not yet visible")
    return row


def _goal_key(portfolio_id, security_id, path):
    if path not in PATHS:
        raise ValueError("unknown opportunity path")
    return _json([_id(portfolio_id), _id(security_id), path])


_GOAL_FIELDS = ("lookback", "valid_until", "review_at", "review_condition", "liquidity_needed_at",
                "fund_use", "budget", "currency", "risk_preference", "payoff_horizon", "review_interval")


def _goal_proof(db, doc, ref, portfolio, security_id, path, revision, at):
    required = {"source_ref", "version", "available_at", "owner", "portfolio_id", "portfolio_sha256",
                "mode", "security_id", "path", "revision", "fields", "transfer_id", "receipt_id"}
    if type(doc) is not dict or doc.keys() != required or type(doc["fields"]) is not dict:
        return None
    if (doc["fields"].keys() != set(_GOAL_FIELDS) or type(doc["revision"]) is not int
            or doc["revision"] != revision or doc["source_ref"] != ref
            or doc["portfolio_sha256"] != portfolio["sha256"] or doc["portfolio_id"] != portfolio["key"]
            or doc["owner"] != portfolio["owner"] or doc["mode"] != portfolio["mode"]
            or doc["security_id"] != security_id or doc["path"] != path
            or _stamp(portfolio["recorded_at"]) > _stamp(doc["available_at"])):
        return None
    for name in ("source_ref", "version", "transfer_id", "receipt_id"):
        _text(doc[name])
    return _snapshot_proof(db, doc, ref, "goal/" + ref, "investment.goal.v1", at)


def _goal_matches(db, item, portfolio, security_id, path):
    if (item["kind"] != "goal" or item["key"] != _goal_key(portfolio["key"], security_id, path)
            or item["portfolio_id"] != portfolio["key"] or item["security_id"] != security_id
            or item["path"] != path or item["mode"] != portfolio["mode"]
            or item.get("portfolio_sha256") != portfolio["sha256"]):
        return False
    fields = {k: item[k] for k in _GOAL_FIELDS}
    if any(item.get(k) != value for k, value in _goal_review(fields).items()):
        return False
    if item.get("origin") == "manual":
        return "proof" not in item
    proof = item.get("proof")
    if item.get("origin") != "snapshot" or not isinstance(proof, dict):
        return False
    doc = proof.get("document")
    return (isinstance(doc, dict) and doc.get("fields") == fields
            and _goal_proof(db, doc, doc.get("source_ref"), portfolio, security_id, path,
                            item["revision"], item["recorded_at"]) == proof)


def import_goal(db, portfolio_id, security_id, path, revision, *, source_ref, recorded_at, verifier):
    """Resolve the original at the host. Request fields cannot override any delivered term."""
    _goal_key(portfolio_id, security_id, path)
    _version(revision)
    ref = _text(source_ref)
    doc = verifier(ref) if callable(verifier) else None
    with _registration(db):
        portfolio = _visible_ref(db, "portfolio", portfolio_id, 1, recorded_at)
        proof = _goal_proof(db, doc, ref, portfolio, security_id, path, revision, recorded_at)
        if not proof:
            raise PermissionError("unverified investment goal")
        result = _write_goal(db, portfolio, security_id, path, revision, recorded_at, doc["fields"], proof)
        stored = _get(db, "goal", result["key"], revision)
        if stored != result or not _goal_matches(db, stored, portfolio, security_id, path):
            raise PermissionError("goal evidence changed during import")
        return stored


def save_goal(db, portfolio_id, security_id, path, revision, *, recorded_at,
              lookback=None, valid_until=None, review_at=None, review_condition=None,
              liquidity_needed_at=None, fund_use=None, budget=None, currency=None,
              risk_preference=None, payoff_horizon=None, review_interval=None):
    """Local form only. External records enter via import_goal."""
    portfolio = _visible_ref(db, "portfolio", portfolio_id, 1, recorded_at)
    fields = dict(lookback=lookback, valid_until=valid_until, review_at=review_at,
                  review_condition=review_condition, liquidity_needed_at=liquidity_needed_at,
                  fund_use=fund_use, budget=budget, currency=currency, risk_preference=risk_preference,
                  payoff_horizon=payoff_horizon, review_interval=review_interval)
    return _write_goal(db, portfolio, security_id, path, revision, recorded_at, fields, None)


def _write_goal(db, portfolio, security_id, path, revision, recorded_at, fields, proof):
    portfolio_id = portfolio["key"]
    key = _goal_key(portfolio_id, security_id, path)
    origin = dict(origin="manual") if proof is None else dict(origin="snapshot", proof=proof)
    return _append(db, "goal", key, revision, dict(fields, **origin, **_goal_review(fields),
                   portfolio_sha256=portfolio["sha256"], portfolio_id=portfolio_id,
                   mode=portfolio["mode"], path=path, security_id=security_id), recorded_at)


def _goal_review(fields):
    valid_until = fields["valid_until"]
    review_at = fields["review_at"]
    liquidity_needed_at = fields["liquidity_needed_at"]
    budget, currency = fields["budget"], fields["currency"]
    for name in ("lookback", "review_condition", "fund_use", "risk_preference", "payoff_horizon", "review_interval"):
        if fields[name] is not None:
            _text(fields[name])
    for value in (valid_until, review_at, liquidity_needed_at):
        if value is not None:
            _stamp(value)
    if budget is not None:
        _number(budget, positive=True)
    if currency is not None and currency not in CURRENCIES:
        raise ValueError("unsupported planning currency")
    conflicts = []
    if valid_until and liquidity_needed_at and _stamp(liquidity_needed_at) < _stamp(valid_until):
        conflicts.append("funds_needed_before_opportunity_end")
    missing = [k for k in _GOAL_FIELDS if fields[k] is None]
    return dict(missing=missing, conflicts=conflicts, user_decisions=missing + conflicts)


def goals_at(db, portfolio_id, security_id, as_of, *, path=None):
    result = []
    for path in PATHS if path is None else (path,):
        records = _history(db, "goal", _goal_key(portfolio_id, security_id, path), as_of)
        if records:
            goal = records[-1]
            portfolio = _visible_ref(db, "portfolio", portfolio_id, 1, goal["recorded_at"])
            if not _goal_matches(db, goal, portfolio, security_id, path):
                raise PermissionError("goal source or portfolio changed")
            due = [key for key in ("review_at", "valid_until")
                   if goal[key] is not None and _stamp(goal[key]) <= _stamp(as_of)]
            result.append(dict(goal, review_due=due))
    return result


def _limits(values):
    if not isinstance(values, dict) or values.keys() - set(LIMITS):
        raise ValueError("unknown risk field")
    result = {k: values.get(k) for k in LIMITS}
    for key, value in result.items():
        if value is None:
            continue
        if key.endswith("_action"):
            if value not in ("block_new", "pause_and_review"):
                raise ValueError("unsupported risk action")
        elif key == "max_positions":
            if type(value) is str and re.fullmatch(r"[0-9]{1,6}", value):
                value = int(value)
            if type(value) is not int or not 0 <= value <= 999999:
                raise ValueError("invalid position count")
            result[key] = value
        else:
            _number(value, percent=key in ("max_position_pct", "max_drawdown_pct"))
    return result


def save_draft(db, portfolio_id, revision, *, recorded_at, source_ref, goals, principles=(),
               scope=None, benchmark=None, currency=None, budget=None, cash_requirement=None,
               risk_preference=None, soft_preferences=(), account_limits=None, strategy_limits=None,
               expires_at=None, pending_fields=()):
    portfolio = _visible_ref(db, "portfolio", _id(portfolio_id), 1, recorded_at)
    missing = _texts(pending_fields)
    goal_refs, principle_refs = [], []
    goal_keys, principle_ids = set(), set()
    for security, path, version in goals:
        key = _goal_key(portfolio_id, security, path)
        if key in goal_keys:
            raise ValueError("duplicate goal binding")
        goal_keys.add(key)
        goal = _visible_ref(db, "goal", key, version, recorded_at)
        if not _goal_matches(db, goal, portfolio, security, path):
            raise PermissionError("unverified goal binding")
        goal_refs.append([security, path, version, goal["sha256"]])
        missing.extend(goal["conflicts"])
        prefix = f"goal:{security}:{path}."
        missing.extend(prefix + field for field in goal["missing"])
        if currency and goal["currency"] and currency != goal["currency"]:
            missing.append(prefix + "currency")
    for principle_id, version in principles:
        principle = _visible_ref(db, "principle", _id(principle_id), version, recorded_at)
        if principle_id in principle_ids:
            raise ValueError("duplicate principle binding")
        principle_ids.add(principle_id)
        if not _has_sources(db, principle, portfolio["owner"]):
            missing.append("principle:" + principle_id)
        principle_refs.append([principle_id, version, principle["sha256"]])
    if not goal_refs:
        missing.append("goals")
    fields = dict(scope=scope, benchmark=benchmark, currency=currency, budget=budget,
                  cash_requirement=cash_requirement, risk_preference=risk_preference)
    for key, value in fields.items():
        if value is None:
            missing.append(key)
        else:
            _text(value)
    if currency is not None and currency not in CURRENCIES:
        raise ValueError("unsupported currency")
    if budget is not None:
        _number(budget, positive=True)
    if cash_requirement is not None:
        _number(cash_requirement)
        if budget and Decimal(cash_requirement) > Decimal(budget):
            missing.append("cash_requirement_exceeds_budget")
    if expires_at is not None and _stamp(expires_at) <= _stamp(recorded_at):
        raise ValueError("expired draft")
    if not portfolio["account_alias"] or not portfolio["capacity_ref"]:
        missing.append("account_binding")
    for key, limits in (("account_limits", account_limits), ("strategy_limits", strategy_limits)):
        fields[key] = _limits({} if limits is None else limits)
        missing.extend(f"{key}.{k}" for k, v in fields[key].items() if v is None)
    return _append(db, "policy", portfolio_id, revision, dict(fields,
        event="draft", source_ref=_text(source_ref), portfolio_id=portfolio_id,
        strategy_id=portfolio["strategy_id"], owner=portfolio["owner"], mode=portfolio["mode"],
        account_id=portfolio["account_alias"], capacity_ref=portfolio["capacity_ref"],
        goals=goal_refs, principles=principle_refs, expires_at=expires_at,
        soft_preferences=_texts(soft_preferences), missing=sorted(set(missing))), recorded_at)


def _within_policy_window(record, cutoff):
    """Check supplied policy clocks against a UTC cutoff without granting authority."""
    for field in ("available_at", "first_visible_at", "effective_at"):
        if field in record and _stamp(record[field]) > cutoff:
            return False
    for field in ("expires_at", "valid_until", "withdrawn_at"):
        if record.get(field) is not None and _stamp(record[field]) <= cutoff:
            return False
    return True


def _approval(db, draft, decision, cutoff):
    """Resolve this instruction in the host's own authority stream at the knowledge cutoff.

    A later decision, even another grant, never silently substitutes for the exact
    version used at registration. Only approval of this planning action is relevant.
    """
    ref = decision["source_ref"]
    cur = _records(db, "control_authority_event")
    row = cur.execute("""SELECT object_key FROM main.control_authority_event
        WHERE kind='decision' AND event_id=?""", (ref,)).fetchone()
    if not row:
        return None
    key = row[0]
    history = authority.handle(cur, "decision", {"decision_id": key}, now=cutoff)["history"]
    visible = [r for r in history if _stamp(r["recorded_at"]) <= cutoff]
    if not visible:
        return None
    current = visible[-1]
    if (current["event_id"] != ref or current["decision_id"] != key
            or current["actor"] != draft["owner"] or current["source_sha256"] != decision["source_sha256"]
            or current["issued_at"] != _stamp(decision["issued_at"])
            or current["valid_from"] != _stamp(decision["effective_at"])
            or current["max_minor"] != 0 or current["revision"] != len(visible)):
        return None
    request = dict(decision_id=key, revision=current["revision"], subject=draft["account_id"],
                   object_id=draft["portfolio_id"], object_version=draft["sha256"],
                   currency=draft["currency"], amount_minor=0, scope="policy." + decision["action"])
    # The policy can register a scheduled instruction, never use it early.
    when = max(cutoff, current["valid_from"])
    if authority._decision_history_status(visible, request, when)["status"] != "applicable":
        return None
    return dict(decision_id=key, revision=current["revision"], digest=contracts.digest(current))


def _authorized(db, item, confirmation, cutoff):
    pin = confirmation.get("authority")
    if not pin or pin != _approval(db, item, confirmation, cutoff):
        return False
    portfolio = _visible_ref(db, "portfolio", item["portfolio_id"], 1, item["recorded_at"])
    for security, path, version, expected in item["goals"]:
        record = _get(db, "goal", _goal_key(item["portfolio_id"], security, path), version)
        if (record["sha256"] != expected or record["revision"] != version
                or not _goal_matches(db, record, portfolio, security, path)):
            return False
    for key, version, expected in item["principles"]:
        record = _get(db, "principle", key, version)
        if (record["sha256"] != expected or record["key"] != key or record["revision"] != version
                or not _has_sources(db, record, item["owner"])):
            return False
    return True


def policy_at(db, portfolio_id, *, as_of, read_at):
    """Replay visible records at as_of. read_at is the caller's actual read clock.

    The inclusive knowledge cutoff cannot exceed the read clock. Withdrawals
    and expirations never resurrect superseded policies. configuration is for
    actual planning only. Other modes can inspect their own effective policy.
    """
    cutoff = _stamp(as_of)
    if cutoff > _stamp(read_at):
        raise ValueError("future knowledge cutoff")
    history = _history(db, "policy", _id(portfolio_id), as_of)
    drafts = {r["revision"]: r for r in history if r["event"] == "draft"}
    decisions = [r for r in history if r["event"] != "draft" and _stamp(r["effective_at"]) <= cutoff]
    confirmed = [r for r in decisions if r["event"] == "confirm"]
    draft = next(reversed(drafts.values()), None)
    active = configuration = None
    status = "draft" if draft else "missing"
    withdrawn = {r["draft_revision"]: r for r in decisions if r["event"] == "withdraw"}
    # A future replacement cancelled before its start never displaces the
    # previous policy. A withdrawal after activation ends the current version.
    def visible_from(event):
        return max(_stamp(event["effective_at"]), _stamp(event["recorded_at"]))

    def cancelled_before_start(event):
        repeal = withdrawn.get(event["draft_revision"])
        start = visible_from(event)
        return repeal and _stamp(repeal["recorded_at"]) < start and _stamp(repeal["effective_at"]) <= start

    started = [r for r in confirmed if not cancelled_before_start(r)]
    if withdrawn and not started:
        status = "withdrawn"
    if started:
        confirmation = max(started, key=lambda r: r["draft_revision"])
        version = confirmation["draft_revision"]
        item = drafts[version]
        if (item["sha256"] != confirmation["draft_sha256"] or item["portfolio_id"] != portfolio_id
                or item["owner"] != confirmation["actor"]):
            raise ValueError("policy confirmation mismatch")
        if version in withdrawn:
            status = "withdrawn"
        elif item["expires_at"] and _stamp(item["expires_at"]) <= cutoff:
            status = "expired"
        elif not _authorized(db, item, confirmation, cutoff):
            status = "unverified"
        else:
            status = "effective"
            active = dict(item, status=status, effective_at=confirmation["effective_at"],
                          first_visible_at=visible_from(confirmation), confirmation_ref=confirmation["source_ref"])
            if active["mode"] == "actual_planning" and not active["missing"] and active["scope"] == "nasdaq_common_stock":
                configuration = active
    return dict(status=status, effective=active, configuration=configuration, latest_draft=draft,
                history=history, as_of=as_of, read_at=read_at,
                risk_status="configured" if configuration else "missing_configuration")


def _check_basis(db, item):
    """Reopen the exact inputs of a confirmed draft, never the latest edits."""
    at, pid = item["recorded_at"], item["portfolio_id"]
    portfolio = _visible_ref(db, "portfolio", pid, 1, at)
    for key in ("owner", "strategy_id", "capacity_ref", "mode", "account_id"):
        if portfolio["account_alias" if key == "account_id" else key] != item[key]:
            raise ValueError("policy portfolio mismatch")
    for name, version, digest in item["principles"]:
        if _visible_ref(db, "principle", name, version, at)["sha256"] != digest:
            raise ValueError("policy principle mismatch")
    for security, path, version, digest in item["goals"]:
        key = _goal_key(pid, security, path)
        if _visible_ref(db, "goal", key, version, at)["sha256"] != digest:
            raise ValueError("policy goal mismatch")


def checked_reference(db, ref, *, as_of, read_at, version=None, require_current=False):
    """Resolve a cached claim against the registry. No approval or execution rights."""
    cutoff, actual = _stamp(as_of), _stamp(read_at)
    if cutoff > actual:
        raise ValueError("future knowledge cutoff")
    if (not ref or ref.get("status", "effective") != "effective"
            or not _within_policy_window(ref, cutoff)
            or (require_current and not _within_policy_window(ref, actual))):
        return None
    pin = version if version is not None else ref.get("version")
    local = isinstance(pin, str) and re.fullmatch("[0-9a-f]{64}", pin)
    if not db.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='inv_policy_record'").fetchone():
        # Isolated adapters accept opaque external versions only. A missing
        # local registry can never turn a local digest into an external fact.
        if local or str(ref.get("source", "")).startswith("policy/"):
            return None
        return ref
    if (not local or ref.get("version", pin) != pin or ref.get("sha256", pin) != pin
            or ("read_at" in ref and (ref["read_at"] is None or _stamp(ref["read_at"]) > cutoff))):
        return None
    rows = db.execute("SELECT key FROM main.inv_policy_record WHERE kind='policy' AND digest=?", (pin,)).fetchall()
    if len(rows) != 1:
        return None
    pid = rows[0][0]
    source = "policy/" + pid
    if ref.get("source", source) != source:
        return None
    item = policy_at(db, pid, as_of=cutoff, read_at=actual)["configuration"]
    if not item or item["sha256"] != pin:
        return None
    if ("read_at" in ref and _stamp(ref["read_at"]) < item["first_visible_at"]
            or "available_at" in ref and _stamp(ref["available_at"]) < item["first_visible_at"]):
        return None
    for clock in ("first_visible_at", "effective_at"):
        if clock in ref and _stamp(ref[clock]) != _stamp(item[clock]):
            return None
    for field in ("portfolio_id", "owner", "account_id", "strategy_id", "scope", "mode", "confirmation_ref"):
        if field in ref and ref[field] != item[field]:
            return None
    if require_current and actual != cutoff:
        latest = policy_at(db, pid, as_of=actual, read_at=actual)["configuration"]
        if not latest or latest["sha256"] != pin:
            return None
    _check_basis(db, item)
    return dict(source=source, version=pin, locator=item["confirmation_ref"])


def import_decision(db, source_ref, *, recorded_at, verifier):
    """Trusted adapter resolves the original human instruction independently.

    Required verified claims are actor, portfolio_id, draft_revision, draft_sha256,
    action, issued_at, effective_at and source_sha256. The immutable draft binds
    owner, mode, account, portfolio, scope, terms and expiry in its digest.
    """
    _text(source_ref)
    claims = verifier(source_ref) if callable(verifier) else None
    required = {"actor", "portfolio_id", "draft_revision", "draft_sha256", "action",
                "issued_at", "effective_at", "source_sha256"}
    if type(claims) is not dict or claims.keys() != required:
        raise PermissionError("verified native human decision required")
    action = claims["action"]
    if action not in ("confirm", "withdraw") or not re.fullmatch("[a-f0-9]{64}", _text(claims["source_sha256"])):
        raise ValueError("invalid decision")
    pid = _id(claims["portfolio_id"])
    version = _version(claims["draft_revision"])
    draft = _get(db, "policy", pid, version)
    if (draft["event"] != "draft" or draft["sha256"] != claims["draft_sha256"]
            or draft["owner"] != claims["actor"]):
        raise PermissionError("decision binding mismatch")
    issued = _stamp(claims["issued_at"])
    effective = _stamp(claims["effective_at"])
    if not _stamp(draft["recorded_at"]) <= issued <= _stamp(recorded_at) or issued > effective:
        raise ValueError("decision outside time bounds")
    data = dict(claims, source_ref=source_ref, event=action)
    prior = db.execute("SELECT body,digest FROM main.inv_policy_record WHERE decision_ref=?", (source_ref,)).fetchone()
    if prior:
        previous = _decode(prior)
        if any(previous[k] != v for k, v in data.items()):
            raise ValueError("decision reference reused")
        if _stamp(previous["recorded_at"]) > _stamp(recorded_at):
            raise ValueError("decision not yet visible")
        if not _authorized(db, draft, previous, _stamp(recorded_at)):
            raise PermissionError("decision or underlying evidence no longer valid")
        return previous
    state = policy_at(db, pid, as_of=recorded_at, read_at=recorded_at)
    history = state["history"]
    related = [r for r in history if r.get("draft_revision") == version]
    if action == "confirm":
        if related or state["latest_draft"]["revision"] != version:
            raise ValueError("stale or already decided draft")
        if draft["missing"]:
            raise ValueError("missing configuration: " + ", ".join(draft["missing"]))
        for security, path, _, digest in draft["goals"]:
            members = account_members(db, owner=draft["owner"], account_alias=draft["account_id"],
                                      capacity_ref=draft["capacity_ref"], mode=draft["mode"], as_of=recorded_at,
                                      security_id=security, path=path, portfolio_id=pid)
            if [m["goal"]["sha256"] for m in members if m["key"] == pid] != [digest]:
                raise ValueError("stale goal binding")
        for principle_id, _, digest in draft["principles"]:
            principle = principle_at(db, principle_id, recorded_at)
            if (not principle or principle["sha256"] != digest
                    or not _has_sources(db, principle, draft["owner"])):
                raise ValueError("stale principle binding")
        if draft["expires_at"] and _stamp(draft["expires_at"]) <= max(effective, _stamp(recorded_at)):
            raise ValueError("policy expired before activation")
    else:
        current = state["effective"]
        scheduled = related and _stamp(related[0]["effective_at"]) > _stamp(recorded_at)
        if not scheduled and (not current or current["revision"] != version):
            raise ValueError("withdrawal target is not current")
        if not related or related[-1]["event"] != "confirm" or issued < _stamp(related[-1]["issued_at"]):
            raise ValueError("withdrawal requires exact confirmed version")
    cutoff = _stamp(recorded_at)
    proof = _approval(db, draft, data, cutoff)
    if not proof:
        raise PermissionError("matching current control decision required")
    data["authority"] = proof
    with _registration(db):
        record = _append(db, "policy", pid, history[-1]["revision"] + 1, data, recorded_at,
                         decision_ref=source_ref)
        if (_approval(db, draft, data, cutoff) != proof
                or action == "confirm" and not _authorized(db, draft, data, cutoff)):
            raise PermissionError("policy sources changed during registration")
        return record
